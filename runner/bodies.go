package runner

// The bodies of a turn's model calls, of a turn on its tool's own login
// (queue.Attempt.OwnLogin): its calls went from this runner's gateway to the
// vendor, which kept their requests and replies in this runner's store, and
// control's relay never saw them. They go to control with the turn's events,
// in the same record batches and through the same outbox (protocol 10), so
// control's record holds them as it holds a relayed call's: the record on
// control is the only source of truth.
//
// The gateway keeps a body after its call's events (gateway/bodies.go), so a
// body may not be there yet when its event goes. Each call the forward sends
// a model.requested of is owed until its request and reply went, or until
// the turn settled (drainOne): a body not kept by then never will be (the
// gateway's queue dropped it, or its adapter keeps none). The owed calls are
// kept with the outbox entry, so a runner that starts next still sends them.
// Every credential the runner handled is hidden in a body, in its store and
// again here, before its hash is taken; control hides its own too, and
// holds no piece whose bytes that changes (store.KeepPiece).
//
// Every body goes one way, whatever its size (jobs.RecordBatch): each piece
// in fixed-size parts tagged with the whole piece's hash, sent from the part
// control needs next; control joins them and holds the piece only when it
// matches the hash; then the call or reply goes, naming its pieces by hash.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/staysup/agentbus/body"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/redact"
	"github.com/staysup/agentbus/store"
)

// owe is what of a call's bodies control still lacks.
type owe struct {
	Call, Reply bool
}

// owe notes the calls of recs whose bodies control lacks: each model call of
// the turn itself (a probe's are not the turn's), of a turn on its tool's
// own login.
func (at *attempt) owe(recs []store.Record) {
	if !at.isOwnLogin() {
		return
	}
	for _, rec := range recs {
		if rec.Kind != event.ModelRequested {
			continue
		}
		var e struct {
			Turn     string `json:"turn"`
			Exchange string `json:"exchange"`
		}
		if json.Unmarshal(rec.Data, &e) != nil || e.Exchange == "" || e.Turn != at.job.Turn {
			continue
		}
		if at.sent.owed == nil {
			at.sent.owed = map[string]owe{}
		}
		if _, ok := at.sent.owed[e.Exchange]; !ok {
			at.sent.owed[e.Exchange] = owe{Call: true, Reply: true}
		}
	}
}

// attach adds to b what it can of the owed bodies the runner's store holds,
// while the batch stays within MaxRecordBatch and MaxBatch, and answers its
// size. One rule for every body, whatever its size (jobs.RecordBatch): each
// piece of it goes as parts of jobs.PartSize bytes, from the part control
// needs next, and the body goes, naming its manifest piece by hash, once
// control holds every piece. The request or reply itself is a piece too (its
// manifest), so no entry grows with the body. A body naming a piece control
// refused is given up: its events still go, and the runner logs it.
func (at *attempt) attach(b *jobs.RecordBatch, size int) int {
	st := at.r.cfg.Store
	at.sent.init()
	// sending is the next part of each piece after this batch's parts, so
	// a piece two bodies share goes once.
	sending := map[string]int{}
	// A batch holds at most batchCap bytes, but always one item: a batch
	// cut down to one part by a proxy's limit (shrinkBatch) still moves.
	limit := at.r.batchCap()
	room := func(n int) bool {
		empty := size == 0 && len(b.Parts)+len(b.Bodies) == 0
		return len(b.Parts)+len(b.Bodies) < jobs.MaxBatch && (empty || size+n <= limit)
	}
	// ready says the pieces are all held; else it adds their parts to b.
	ready := func(ps []wirePiece) bool {
		all := true
		for _, p := range ps {
			if at.sent.held[p.hash] {
				continue
			}
			all = false
			n := (len(p.bytes) + jobs.PartSize - 1) / jobs.PartSize
			for i := max(at.sent.next[p.hash], sending[p.hash]); i < n; i++ {
				part := p.bytes[i*jobs.PartSize : min((i+1)*jobs.PartSize, len(p.bytes))]
				pn := wireLen(len(part)) + len(p.hash) + 64
				if !room(pn) {
					break
				}
				b.Parts = append(b.Parts, jobs.RecordPart{Hash: p.hash, Index: i, Count: n, Bytes: part})
				sending[p.hash] = i + 1
				size += pn
			}
		}
		return all
	}
	// send adds body x of kind, whose pieces are ps, its manifest last.
	send := func(x, kind string, ps []wirePiece, give *bool) {
		switch {
		case slices.ContainsFunc(ps, func(p wirePiece) bool { return at.sent.refused[p.hash] }):
			at.r.cfg.Logf("job %s: control refused a piece of a model call's %s, so it is left out", at.job.ID, kind)
			*give = false
		case ready(ps):
			if n := len(x) + len(kind) + 64 + 64; room(n) {
				m := ps[len(ps)-1].hash
				b.Bodies = append(b.Bodies, jobs.RecordBody{Exchange: x, Kind: kind, Hash: m})
				hs := make([]string, len(ps))
				for i, p := range ps {
					hs[i] = p.hash
				}
				at.sent.naming[kind+" "+x] = hs
				size += n
			}
		}
	}
	for _, x := range slices.Sorted(mapKeys(at.sent.owed)) {
		// A full batch: the rest is read on its next pass, not now
		// (CodeRabbit: each pass read and hashed every owed body).
		if !room(wireLen(jobs.PartSize) + 256) {
			break
		}
		o := at.sent.owed[x]
		if o.Call {
			if c, found, err := st.CallContext(x, true); err == nil && found {
				send(x, jobs.BodyCall, wireCall(c), &o.Call)
			}
		}
		if o.Reply {
			if r, found, err := st.Reply(x); err == nil && found {
				msg := newWirePiece(r.Message)
				m, _ := json.Marshal(jobs.ReplyManifest{Status: r.Status, Stop: r.Stop, Time: r.Time, Message: msg.hash})
				send(x, jobs.BodyReply, []wirePiece{msg, newWirePiece(m)}, &o.Reply)
			}
		}
		at.setOwe(x, o)
	}
	return size
}

// wirePiece is a piece as it goes to control: its bytes with every
// credential this runner handled hidden, as callErr hides them in the rest
// of what goes to control, and the hash of those bytes.
type wirePiece struct {
	hash  string
	bytes []byte
}

func newWirePiece(b []byte) wirePiece {
	b, _ = redact.Known.HideJSON(b, nil)
	return wirePiece{hash: body.Piece{JSON: b}.Hash(), bytes: b}
}

// wireCall is a call's pieces as they go to control: its top-level fields'
// large values (body.SplitTop), its pieces, and last its manifest naming
// them, with the rest of the top as text between (protocol 14). A large
// value control holds already, as the same list resent on every call, is
// not sent again. The manifest, one per call, still holds the skeleton's
// text and a hash per large value, beside the call's row.
//
// A top whose text is not valid UTF-8 goes whole, as one piece named by Top
// (as protocol 13 sends it): a JSON string would not carry it byte for byte.
func wireCall(c store.CallContext) []wirePiece {
	hidden, _ := redact.Known.HideJSON(c.Request, nil)
	skeleton, tops := body.SplitTop(hidden)
	texts := body.TopText(skeleton, tops)
	cm := jobs.CallManifest{Vendor: c.Vendor, Time: c.Time, Size: c.Size}
	var ps []wirePiece
	if !slices.ContainsFunc(texts, func(t []byte) bool { return !utf8.Valid(t) }) {
		for i, text := range texts {
			if len(text) > 0 {
				cm.TopParts = append(cm.TopParts, jobs.TopPart{Text: string(text)})
			}
			if i < len(tops) {
				wp := newWirePiece(tops[i].JSON)
				cm.TopParts = append(cm.TopParts, jobs.TopPart{Hash: wp.hash})
				ps = append(ps, wp)
			}
		}
	} else {
		top := newWirePiece(hidden)
		cm.Top = top.hash
		ps = append(ps, top)
	}
	for _, p := range c.Pieces {
		wp := newWirePiece(p.JSON)
		cm.Pieces = append(cm.Pieces, jobs.RecordPiece{Kind: p.Kind, Label: p.Label, Hash: wp.hash})
		ps = append(ps, wp)
	}
	m, _ := json.Marshal(cm)
	return append(ps, newWirePiece(m))
}

// wireLen is the length of n bytes in base64, as encoding/json writes them.
func wireLen(n int) int { return base64.StdEncoding.EncodedLen(n) }

func (s *sent) init() {
	if s.held == nil {
		s.held, s.next, s.refused, s.naming = map[string]bool{}, map[string]int{}, map[string]bool{}, map[string][]string{}
	}
}

// bodiesTaken notes control's answer to a batch it took (ack): where each
// piece stands, and the bodies it kept, no longer owed. One that named a
// piece control lacks stays owed, and that piece's parts go again.
func (at *attempt) bodiesTaken(b jobs.RecordBatch, ack jobs.RecordAck) {
	at.sent.init()
	for _, p := range b.Parts {
		at.sent.next[p.Hash] = max(at.sent.next[p.Hash], p.Index+1)
	}
	for h, n := range ack.Next {
		at.sent.next[h] = n
	}
	for _, h := range ack.Held {
		at.sent.held[h] = true
		delete(at.sent.next, h)
	}
	for _, h := range ack.Refused {
		at.sent.refused[h] = true
		delete(at.sent.next, h)
	}
	for _, h := range ack.Missing {
		delete(at.sent.held, h)
		delete(at.sent.next, h)
	}
	for _, bd := range b.Bodies {
		k := bd.Kind + " " + bd.Exchange
		hs := at.sent.naming[k]
		delete(at.sent.naming, k)
		if slices.ContainsFunc(hs, func(h string) bool { return slices.Contains(ack.Missing, h) }) {
			continue
		}
		o := at.sent.owed[bd.Exchange]
		if bd.Kind == jobs.BodyCall {
			o.Call = false
		} else {
			o.Reply = false
		}
		at.setOwe(bd.Exchange, o)
	}
}

// setOwe keeps o for x, or forgets x when nothing of it is owed.
func (at *attempt) setOwe(x string, o owe) {
	if !o.Call && !o.Reply {
		delete(at.sent.owed, x)
		return
	}
	at.sent.owed[x] = o
}

// sendBodies sends the owed bodies the store holds now, in batches of no
// events, and says whether control took them all (as forward does). It goes
// on while each batch moves something on control (sent.moved): a backlog of
// many parts, a batch each behind a proxy's small limit, goes whole in one
// pass. A batch that moves nothing ends the pass: what is owed then goes on
// the outbox's next pass. (Fable 2026-12-23: a pass stopped after 100
// batches, 25 MB at one part a batch, and a flush read it as failed.)
func (at *attempt) sendBodies(ctx context.Context, session string, final bool) (took, answered bool) {
	for {
		if !final && ctx.Err() != nil {
			return false, false
		}
		if len(at.sent.owed) == 0 {
			return true, true
		}
		b := jobs.RecordBatch{Number: at.a.Number}
		size := at.attach(&b, 0)
		if len(b.Parts)+len(b.Bodies) == 0 {
			// Nothing owed is kept yet: the next forward tries again.
			at.r.saveOutbox(at, session, at.sent.after)
			return true, true
		}
		was := at.sent.moved()
		var ack jobs.RecordAck
		took, answered, fived, tooBig := at.send(ctx, b, &ack, final)
		if tooBig {
			at.r.shrinkBatch(size) // as forward: the same parts, in smaller batches
			continue
		}
		if !took {
			at.r.cfg.Logf("job %s: the turn's call bodies could not be sent", at.job.ID)
			// As forward: a refusal is control's answer, and 5xx answers
			// are counted (outbox.go).
			at.mu.Lock()
			if answered {
				at.refused = true
			} else if fived {
				at.fived = true
			}
			at.mu.Unlock()
			return false, answered
		}
		at.bodiesTaken(b, ack)
		// A batch control took: a count of 5xx answers starts again, as
		// in forward, so a transfer that goes on is not given up.
		at.mu.Lock()
		at.fives = 0
		at.mu.Unlock()
		at.r.saveOutbox(at, session, at.sent.after)
		if at.sent.moved() == was {
			// Bodies still owed and nothing moved: not taken yet, so the
			// outbox keeps the attempt for its next pass (CodeRabbit).
			return len(at.sent.owed) == 0, true
		}
	}
}

// moved is where the bodies being sent stand: the calls still owed, the
// pieces held or refused, and each piece's next part. A batch control took
// that leaves it the same moved nothing (sendBodies).
func (s *sent) moved() [4]int {
	next := 0
	for _, n := range s.next {
		next += n
	}
	return [4]int{len(s.owed), len(s.held), len(s.refused), next}
}

// owedList is the calls still owed, for the outbox entry.
func (at *attempt) owedList() []string {
	return slices.Sorted(mapKeys(at.sent.owed))
}

func mapKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}
