package runner

// A runner's turn in control's record, while it runs (Config.Forward): the
// turn's events from the runner's own record, and its model calls with their
// pieces and replies, so a cockpit on control shows the turn live, and an
// agent's request tree is known to control when the agent asks another. The
// same is sent once more when the turn ends; what control holds already is
// not stored twice. What control has not taken stays in the runner's own
// store, and the outbox (outbox.go) sends it later: after the turn ended, or
// from the next runner of the machine.
//
// Who records a call is the gateway that sends it to the vendor
// (jobs/own.go). A turn on its tool's own login (queue.Attempt.OwnLogin, as
// control's start pinned it) sent its calls to the vendor from this runner's
// gateway, which recorded them: the runner sends all of them, their plan
// readings and its agent's probes (no turn, the run named as run) too, with
// the turn. Of any other turn, a runner that holds
// no secret (Config.NoSecrets) sends none of its model calls: each went
// through control's relay, which recorded it from its own copy
// (jobs/relay.go). It sends what only it sees: the turn's own events, and of
// a call's events only those its gateway made itself (relayOnly). A call that
// never reached control reached no vendor: it stays in the runner's own
// record and log.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/redact"
	"github.com/staysup/agentbus/store"
)

// relayOnly are the kinds of a call's events (those with an exchange) that
// the runner's gateway makes and control's relay cannot: own replay's refusal
// and its history steps (history.shortened, history.compacted), the notes it
// added (context.added) or held back (note.held), the guard's, and a call the runner's gateway refused on its own, before it
// reached control's relay (refuseCall, for an unrecorded path or a bad header:
// no credential is added and the call is sent nowhere, so the relay never sees
// it). Every other event of a relayed call control records itself.
var relayOnly = map[event.Kind]bool{event.ReplayFailed: true, event.HistoryShortened: true, event.HistoryCompacted: true, event.NoteHeld: true, event.ToolRefused: true,
	event.ApprovalRequested: true, event.ApprovalDecided: true, event.CallRefused: true,
	// A note own replay added to the call (replay/notes.go): control's
	// relay sees the call with it, but only this gateway knows it was a note.
	event.ContextAdded: true}

// relayedCall is true for a call's event that control's relay records itself, so
// a runner that holds no secret leaves it out of what it writes to control's
// record: it carries an exchange and is not one of the few only a gateway makes
// (relayOnly). Every runner forwards by it (forward, below), agentbus up's
// built-in one too, a process of its own since 0.6.7.
func relayedCall(kind event.Kind, hasExchange bool) bool {
	return hasExchange && !relayOnly[kind]
}

// LiveEvery is how often a running turn's new record goes to control, at
// most.
const LiveEvery = 300 * time.Millisecond

// sent is what of an attempt's record control holds.
type sent struct {
	after int64 // the runner's seq of the last event sent
	// owed are the calls of a turn on its tool's own login whose bodies
	// control does not hold yet, by exchange (bodies.go).
	owed map[string]owe
	// held are the pieces control said it holds: a call or reply naming
	// only these can go. next is, for a piece being sent, the part to send
	// next; refused are pieces control will never hold. None is kept on
	// disk: a runner that starts next asks again, and control's answer to
	// its first part says where each piece stands (bodies.go).
	held    map[string]bool
	next    map[string]int
	refused map[string]bool
	// naming is, for each body of the batch in flight ("call x", "reply
	// x"), the pieces it names: one control lacks keeps the body owed.
	naming map[string][]string
}

// live sends the turn's record as it grows, until done closes.
func (at *attempt) live(ctx context.Context, done <-chan struct{}) {
	if !at.r.cfg.Forward || at.r.cfg.Store == nil {
		return
	}
	ch, cancel := at.r.cfg.Store.Notify()
	defer cancel()
	// What the turn's start wrote goes at once: it was written before this
	// listened.
	at.forward(ctx, at.session, false)
	for {
		select {
		case <-done:
			return
		case <-ch:
		}
		at.forward(ctx, at.session, false)
		select {
		case <-done:
			return
		case <-time.After(LiveEvery):
		}
	}
}

// forward sends what control lacks of the turn's events in session, and says
// whether control holds them all now (true when nothing is forwarded: the
// runner writes control's own record), and whether control answered every
// batch it was sent: taken, or refused, which control decided. It sends a batch at
// a time, from the runner's own record. A batch that cannot be sent waits for
// the next time; at the end (final) each is tried while the attempt is live,
// as the finish is (await, forEnd), so a turn that ended while control was
// away is whole in its record once it is back. A runner
// holds no secret, so each of its model calls went through control's relay,
// which recorded the call from its own copy; the runner sends only the events
// the relay cannot (relayedCall), never the calls themselves.
func (at *attempt) forward(ctx context.Context, session string, final bool) (took, answered bool) {
	if !at.r.cfg.Forward || at.r.cfg.Store == nil || session == "" {
		return true, true
	}
	at.fwdMu.Lock()
	defer at.fwdMu.Unlock()
	s := &at.sent
	// The run's own events, and its probes' (no turn, run set): every
	// call the run's agent made, as its gateway recorded it.
	filter := store.Filter{Turn: at.job.Turn, TurnSession: session, Run: true}
	for range 10000 {
		if !final && ctx.Err() != nil {
			// The runner stops or retires: what is not sent stays for the
			// outbox (outbox.go). A post under way is not cut (post). A
			// final forward goes on: the finish waits on it (deliver), and
			// ctx is the runner's, which a shutdown ends (Codex
			// t_0348f68d5c0c5b80).
			return false, false
		}
		recs, more, err := at.r.cfg.Store.Page(s.after, filter, jobs.MaxBatch, MaxRecordBatch)
		if err != nil {
			return false, true // the runner's own record: nothing to ask control
		}
		if len(recs) == 0 {
			break
		}
		b := jobs.RecordBatch{Number: at.a.Number}
		size, last, taken := 0, s.after, 0
		limit := at.r.batchCap()
		var big *store.Record
		for _, rec := range recs {
			if at.r.cfg.NoSecrets && !at.isOwnLogin() && relayedCall(rec.Kind, hasExchange(rec.Data)) {
				// The relay recorded it.
				last, taken = rec.Seq, taken+1
				continue
			}
			if len(rec.Data) > limit && len(rec.Data) > onePartWire {
				// Too big for a batch: it goes alone, in parts (sendEvent),
				// once the events before it went.
				if len(b.Events) == 0 {
					big = &rec
				}
				break
			}
			if size > 0 && size+len(rec.Data) > limit {
				break
			}
			b.Events = append(b.Events, rec.Data)
			size += len(rec.Data)
			last, taken = rec.Seq, taken+1
		}
		if big != nil {
			if took, answered := at.sendEvent(ctx, *big, final); !took {
				return false, answered
			}
			at.owe([]store.Record{*big})
			s.after = big.Seq
			at.mu.Lock()
			at.fives = 0
			at.mu.Unlock()
			at.r.saveOutbox(at, session, big.Seq)
			continue
		}
		// The bodies of the turn's calls go with its events, as far as the
		// batch has room (bodies.go).
		at.owe(recs[:taken])
		size = at.attach(&b, size)
		var ack jobs.RecordAck
		if len(b.Events) > 0 || len(b.Parts)+len(b.Bodies) > 0 {
			took, answered, fived, tooBig := at.send(ctx, b, &ack, final)
			if tooBig {
				// A proxy refused it as too large: the same events again,
				// in a batch half the size (shrinkBatch).
				at.r.shrinkBatch(size)
				continue
			}
			if !took {
				at.unsent(answered, fived)
				return false, answered
			}
		}
		s.after = last
		at.bodiesTaken(b, ack)
		// Control holds the record up to here: the outbox's cursor moves,
		// and a count of 5xx answers starts again.
		at.mu.Lock()
		at.fives = 0
		at.mu.Unlock()
		at.r.saveOutbox(at, session, last)
		if !more && taken == len(recs) {
			break
		}
	}
	// What bodies are still owed and kept now go on their own: a body is
	// kept after its call's events are (gateway/bodies.go).
	return at.sendBodies(ctx, session, final)
}

// unsent notes a record batch control did not take (forward, sendEvent).
func (at *attempt) unsent(answered, fived bool) {
	at.r.cfg.Logf("job %s: the turn's record could not be sent", at.job.ID)
	at.mu.Lock()
	defer at.mu.Unlock()
	if answered {
		// Control's answer, not a failure to reach it: the outbox lets the
		// attempt go on it (outbox.go).
		at.refused = true
	} else if fived {
		// Control is there and failing: the outbox counts these and gives
		// up after recordTries (outbox.go).
		at.fived = true
	}
}

// onePartWire is about the most bytes one part of an event takes in a batch
// (jobs.PartSize of it, in base64, and its fields). An event no bigger than
// that goes alone, as any event does: in parts it would take no fewer bytes
// a batch, so one that went alone before still does (sendEvent).
var onePartWire = wireLen(jobs.PartSize) + 256

// maxEventBytes is event.MaxEventBytes, a variable so a test can lower it.
var maxEventBytes = event.MaxEventBytes

// sendEvent sends rec, an event too big for a batch, alone, as a piece in
// parts of jobs.PartSize bytes, one way with a body's pieces (bodies.go):
// from the part control needs next, as many parts a batch as the batch's
// size allows, each batch naming the piece (EventPiece). Control takes the
// event once the piece is whole, as the batch's one event, and answers its
// hash in Held; the runner goes on past it only then, so the turn's events
// keep their order and the event is stored once, by its own id, whatever is
// sent again. Its credentials are hidden before its hash is taken, as a
// batch's are (callLimit). One bigger than event.MaxEventBytes goes as a
// record.left_out in its place (sendLeftOut).
//
// Where each part stands is control's to say (RecordAck.Next): after a
// restart of control it asks for part 0 again, after a restart of the
// runner it says the part it holds next. Two answers of control are tries
// that did not get through, by the runner's one rule (await.go):
//
//   - It took none of the parts: it has no room for the event now
//     (jobs/eventjoin.go). At a turn's end the same parts go again, with the
//     wait's own backoff, for the attempt's lease as the end's other waits
//     (waitRoom); then the finish goes and the record stays in the outbox.
//     Elsewhere the pass ends as one with no answer (at.noRoom), and a
//     flush that ends on it says so (FlushNoRoom).
//   - It asks for part 0 again after every part went: it lost the event
//     between its last part and its store (a restart). That counts as a
//     batch control failed, and recordTries of them end the send as one.
func (at *attempt) sendEvent(ctx context.Context, rec store.Record, final bool) (took, answered bool) {
	data, _ := redact.Known.HideJSON(rec.Data, wireJSON)
	if len(data) > maxEventBytes {
		return at.sendLeftOut(ctx, rec, int64(len(data)), final)
	}
	sum := sha256.Sum256(data)
	h := hex.EncodeToString(sum[:])
	key := "event " + h
	n := (len(data) + jobs.PartSize - 1) / jobs.PartSize
	at.sent.init()
	restarts := 0
	for range 10000 {
		if !final && ctx.Err() != nil {
			return false, false
		}
		from := at.sent.next[key]
		if from >= n {
			from = 0
		}
		b := jobs.RecordBatch{Number: at.a.Number, EventPiece: h}
		size, limit := 0, at.r.batchCap()
		for i := from; i < n; i++ {
			part := data[i*jobs.PartSize : min((i+1)*jobs.PartSize, len(data))]
			pn := wireLen(len(part)) + len(h) + 64
			if len(b.EventParts) > 0 && (size+pn > limit || len(b.EventParts) >= jobs.MaxBatch) {
				break
			}
			b.EventParts = append(b.EventParts, jobs.RecordPart{Hash: h, Index: i, Count: n, Bytes: part})
			size += pn
		}
		var ack jobs.RecordAck
		took, answered, fived, tooBig := at.send(ctx, b, &ack, final)
		if took && !slices.Contains(ack.Held, h) && ack.Next[h] == from {
			at.mu.Lock()
			at.noRoom = true
			at.mu.Unlock()
			if !final {
				at.r.cfg.Logf("job %s: control has no room now for an event of %d bytes; it goes again on a later pass", at.job.ID, len(data))
				at.mu.Lock()
				at.heard = noAnswer // a try that did not get through, while control answered (drainOne)
				at.mu.Unlock()
				return false, false
			}
			var end awaitEnd
			if ack, end, took, answered, fived, tooBig = at.waitRoom(ctx, b, h, from); end != awaitHeard {
				switch {
				case end == awaitUnreached || (end == awaitUnusable && !fived):
					at.r.cfg.Logf("job %s: control had no room for an event of %d bytes for the attempt's lease; the finish goes, and the record stays in the outbox", at.job.ID, len(data))
					at.mu.Lock()
					at.unreached = true
					at.mu.Unlock()
					return false, false
				case end == awaitUnusable:
					at.unsent(true, true) // control's own failure, recordTries in a row
					return false, true
				}
				return false, false
			}
		}
		if tooBig {
			at.r.shrinkBatch(size)
			continue
		}
		if !took {
			at.unsent(answered, fived)
			return false, answered
		}
		if slices.Contains(ack.Held, h) {
			delete(at.sent.next, key)
			return true, true
		}
		next := ack.Next[h]
		if next < from && from+len(b.EventParts) >= n {
			// Every part went and control asks for part 0 again.
			if restarts++; restarts >= recordTries {
				at.r.cfg.Logf("job %s: control lost an event of %d bytes after its last part %d times; it counts as a batch control failed", at.job.ID, len(data), restarts)
				at.unsent(final, true)
				return false, final
			}
		}
		at.sent.next[key] = next
	}
	return false, false
}

// waitRoom sends b, the parts of an event from part from that control had no
// room for, again until it takes a part of them, with the wait's own backoff
// (await): a try it answers with no part taken counts as one that did not
// get through while control is here, and the wait goes on for the
// attempt's lease (forOutcome), as the end's heartbeat and finish do. It
// answers how the wait ended and the last try's answer.
func (at *attempt) waitRoom(ctx context.Context, b jobs.RecordBatch, h string, from int) (ack jobs.RecordAck, end awaitEnd, took, answered, fived, tooBig bool) {
	end = at.await(ctx, forOutcome, func(context.Context) verdict {
		ack = jobs.RecordAck{}
		took, answered, fived, tooBig = at.send(ctx, b, &ack, false)
		switch {
		case tooBig, answered && !took:
			return heard // the caller does as for any batch
		case fived:
			return unusable
		case !took:
			return noAnswer
		case slices.Contains(ack.Held, h) || ack.Next[h] != from:
			return heard
		}
		return noAnswer // answered, and no part taken: still no room
	})
	return ack, end, took, answered, fived, tooBig
}

// sendLeftOut sends, in the place of rec, an event of n bytes bigger than
// event.MaxEventBytes, a record.left_out that names it: its id, kind and
// size, never any of its content. Its id is rec's with .left_out added, so
// one sent again is stored once.
func (at *attempt) sendLeftOut(ctx context.Context, rec store.Record, n int64, final bool) (took, answered bool) {
	var e struct {
		ID      string     `json:"id"`
		Kind    event.Kind `json:"kind"`
		Session string     `json:"session"`
		Turn    string     `json:"turn"`
		Run     string     `json:"run"`
		Probe   bool       `json:"probe"`
		Time    time.Time  `json:"time"`
	}
	_ = json.Unmarshal(rec.Data, &e)
	at.r.cfg.Logf("job %s: an event of the turn of %d bytes is bigger than an event may be; a record.left_out goes in its place", at.job.ID, n)
	out, _ := json.Marshal(event.Event{ID: e.ID + ".left_out", Kind: event.RecordLeftOut, Time: e.Time, Session: e.Session, Turn: e.Turn,
		Run: e.Run, Probe: e.Probe, Text: event.LeftOutText(n), LeftOut: &event.LeftOut{Event: e.ID, Kind: e.Kind, Bytes: n}})
	var ack jobs.RecordAck
	took, answered, fived, _ := at.send(ctx, jobs.RecordBatch{Number: at.a.Number, Events: []json.RawMessage{out}}, &ack, final)
	if !took {
		at.unsent(answered, fived)
	}
	return took, answered
}

// batchBytes is about the bytes b takes on the wire: its events as they
// are, its parts in base64, and a little for each item's fields.
func batchBytes(b jobs.RecordBatch) int {
	n := 0
	for _, e := range b.Events {
		n += len(e) + 2
	}
	for _, p := range b.Parts {
		n += wireLen(len(p.Bytes)) + 128
	}
	for _, p := range b.EventParts {
		n += wireLen(len(p.Bytes)) + 128
	}
	return n + 256*len(b.Bodies)
}

// hasExchange says whether an event's data names a model call's exchange.
func hasExchange(data []byte) bool {
	var e struct {
		Exchange string `json:"exchange"`
	}
	return json.Unmarshal(data, &e) == nil && e.Exchange != ""
}

// send posts the record batch b: once, or when final until control
// answers while the attempt is control's (await, forEnd). It says whether
// control took it, whether control answered at all: a refusal is an
// answer (control decided), no answer is not; and whether its last answer
// was control's own 5xx (await.go), the one answer that may give a record
// up.
//
// Such an answer is tried recordTries times, then counted as an answer: the
// record is given up, the finish goes, and control closes the run whose end
// it did not get (jobs.closeOpenRuns). That is Buildkite's rule for a job's
// log chunks (agent/run_job.go: failed chunks are counted, the finish is not
// held for them). No answer at all (control away, as in a restart, or a
// proxy's 502 for it) is waited out like the finish, until the rule says
// control is here and this batch does not get through (await.go), or its
// replies cannot be read: then the wait ends with at.unreached set, the
// record stays in the outbox for the drain (never given up by this), and a
// final forward lets the finish go (deliver).
// recordTries is how many such answers in a row a call takes before it is
// given up: a final record batch (send), a wait for control (await).
const recordTries = 3

// A batch a proxy refused as too large (an unmarked 413, errTooLarge) and
// that holds more than one item ends at once with tooBig, and nothing else
// set: the caller sends the same items again in batches half the size
// (shrinkBatch). One item alone that is refused so is no answer, as any
// proxy's status is (await.go): it stays in the outbox.
func (at *attempt) send(ctx context.Context, b jobs.RecordBatch, out *jobs.RecordAck, final bool) (took, answered, fived, tooBig bool) {
	fives := 0
	items := len(b.Events) + len(b.Parts) + len(b.Bodies) + len(b.EventParts)
	// One event alone over a part may be cut too: it then goes in parts
	// (sendEvent). One no bigger stays, as any one item does.
	shrinkable := items > 1 || (len(b.Events) == 1 && len(b.Events[0]) > onePartWire)
	bytes := batchBytes(b)
	said := false
	try := func(context.Context) verdict {
		status, err := at.post(ctx, "record", b, out, nil)
		if errors.Is(err, errTooLarge) {
			if shrinkable {
				tooBig = true
				return heard // ends the wait; the caller sends less
			}
			if !said {
				said = true
				at.r.cfg.Logf("job %s: one item of the turn's record is too big for the way to control (a proxy answered 413), even alone; it stays in the outbox", at.job.ID)
			}
			at.mu.Lock()
			at.tooLarge = true
			at.mu.Unlock()
		}
		// The runner's one rule (await.go), with one more for a record:
		// only control's own answer may give it up. Control's own 5xx
		// (unusable with no error from the call) counts towards
		// recordTries. A reply that cannot be read is unusable to the wait,
		// but it may be a proxy's or one cut on the way, never control's
		// word, so it gives nothing up.
		v := verdictOf(status, err)
		took = v == heard && status == http.StatusOK
		if took {
			at.r.batchWent(bytes)
		}
		answered = v == heard
		fived = v == unusable && err == nil
		if fived {
			fives++
		} else {
			fives = 0
		}
		at.mu.Lock()
		at.heard = v
		at.mu.Unlock()
		return v
	}
	if !final {
		try(ctx)
		return took, answered, fived, tooBig
	}
	end := at.await(ctx, forEnd, try)
	if tooBig {
		return false, false, false, true
	}
	switch end {
	case awaitUnusable:
		if fives >= recordTries {
			answered = true // control's own failure, recordTries in a row
			break
		}
		fallthrough // replies that cannot be read: as one that does not get through
	case awaitUnreached:
		at.r.cfg.Logf("job %s: control answers this runner, but the turn's record does not get through; it stays in the outbox", at.job.ID)
		at.mu.Lock()
		at.unreached = true
		at.mu.Unlock()
	}
	return took, answered, fived, false
}

// sessionOf is the turn's session at its end: the result's, or the one it
// started in.
func (at *attempt) sessionOf(f queue.Finish) string {
	if res, _ := queue.ReadResult(f.Result); res.Session != "" {
		return res.Session
	}
	return at.session
}

// isOwnLogin says the attempt's turn runs on its tool's own login, so its
// calls are this runner's to send (queue.Attempt.OwnLogin, pinned by
// control's start).
func (at *attempt) isOwnLogin() bool {
	at.mu.Lock()
	defer at.mu.Unlock()
	return at.a.OwnLogin
}
