package runner

// The runner's own store is two things: where each attempt's record is
// written first, in seq order, and the outbox that sends it to control. What
// control has of it is a cursor per attempt, kept on disk in Outbox and
// moved only when control took a batch (forward). Every runner start, and
// every OutboxEvery after, sends what is past each cursor, whether or not
// the attempt's end was kept (pending.go): a runner stopped mid-turn, before
// its finish was saved, still sends the calls it recorded. An entry goes
// only when control has the attempt's end, the turn's calls have settled on
// this runner's gateways (Config.Settled), and control holds every event of
// the turn: so a call that outlasted the settle's time limit, which only
// marks the turn unsettled, still reaches control. Control stores each
// event id once (store.AppendOnce), so a batch sent again stores nothing
// twice.
//
// Since runner protocol 15 this store is not the sessions' history: a turn
// reads its session's earlier turns from control's record (history.go), and
// only the turn running now from here. So once an entry goes, the runner asks
// control what it lacks of the turn (POST /api/v0/runner/record/held) and,
// when it lacks nothing, removes the turn from this store: its events, its
// probes' and its calls' bodies (store.RemoveTurn). That is NATS JetStream's
// interest retention: a message goes once every reader that wants it has
// acknowledged it. Before 15 this runner's own next turn read its history
// here, a second reader, and nothing was ever removed: 6.5 GB on one Mac by
// 2026-12-14. The OpenTelemetry collector's persistent queue has one reader,
// its exporter, and deletes an item when it confirms it; this store is that
// queue only now that the runner no longer reads it. Under a control older
// than 15, which serves no history, nothing is removed.
//
// From start, beside the jobs, the runner trims what an older runner left:
// each finished turn this store holds that no entry, kept end or running
// attempt names, checked against control the same way, kept whole when
// control lacks even one of its event ids or calls (trim). SQLite reuses the
// freed pages for new writes, so the file stops growing; shrinking it is the
// copy-and-swap tool's work, never the runner's (trim.go).
//
// The outbox is bounded as the collector's queue is. By size: it holds at
// most OutboxMaxEntries attempts, and past that a new turn does not start
// (OutboxFull), as the collector refuses what it cannot queue
// (ErrQueueIsFull) rather than drop what it holds. By age: an attempt the
// drain still has OutboxMaxAge after it entered is given up, as the
// collector's retry gives up after its max elapsed time. And a batch control
// answers with a 5xx recordTries passes in a row is given up, as a turn's
// final send gives one up (send). Both bound only the outbox's entries,
// never the store: a session's history is control's.
//
// Giving an attempt up drops its place only: its events stay in the
// runner's own store, and the runner logs it. Control's record never reads
// such a turn as whole. The drain only reaches an attempt whose finish
// control has (an end not yet sent is kept and left alone) or whose lease
// ran out, and control closes every run of such a turn whose run.ended it
// did not get, unsettled, with plain words (jobs.closeOpenRuns,
// RunNotEndedText; jobs.CloseLost, RunnerLostText). A run.ended the runner
// did send is stored after every event before it, and says unsettled
// itself when a call of the turn outlasted the settle.

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/staysup/agentbus/queue"
)

// OutboxEvery is how often the outbox is read for what control lacks.
const OutboxEvery = 2 * time.Second

// OutboxMaxAge is how long after it entered the outbox an attempt is given
// up when control still lacks part of its record. A week covers a control
// away over a long weekend or a holiday.
const OutboxMaxAge = 7 * 24 * time.Hour

// OutboxMaxEntries is how many attempts the outbox holds at most. Turns that
// start at the same moment each count what is on disk, so it may hold a few
// more: at most the runner's slots (CodeRabbit, 2026-12-03). The cap bounds
// a backlog control never took, so a few more change nothing.
const OutboxMaxEntries = 1000

// outboxEntry is an attempt's place in the outbox: what forward needs to
// send its record, and the cursor. Nothing of the turn's work is in it.
type outboxEntry struct {
	Job      string `json:"job"`
	Turn     string `json:"turn"`
	Session  string `json:"session"`
	Attempt  string `json:"attempt"`
	Number   int    `json:"number"`
	OwnLogin bool   `json:"own_login,omitempty"`
	// After is the runner's seq of the last event control holds.
	After int64 `json:"after"`
	// Opened is when the attempt entered the outbox (OutboxMaxAge).
	Opened time.Time `json:"opened"`
	// Fives is how many passes in a row control answered the batch after
	// After with a 5xx.
	Fives int `json:"fives,omitempty"`
	// Owed are the calls of a turn on its tool's own login whose bodies
	// control does not hold yet (bodies.go): exchanges, nothing of a body.
	Owed []string `json:"owed,omitempty"`
}

func (r *Runner) outboxPath(attemptID string) string {
	return filepath.Join(r.cfg.Outbox, attemptID+".json")
}

// outboxOn says the attempt's record goes through the outbox.
func (r *Runner) outboxOn(at *attempt) bool {
	return r.cfg.Outbox != "" && r.cfg.Forward && r.cfg.Store != nil && at.job.Turn != ""
}

// openOutbox puts the attempt in the outbox, before its agent starts, and
// says why it could not ("" when it is there, or needs no place). A turn
// that has none does not start (work): its record could not outlive this
// runner.
func (r *Runner) openOutbox(at *attempt) string {
	if !r.outboxOn(at) {
		return ""
	}
	if d, err := os.ReadDir(r.cfg.Outbox); err == nil && len(d) >= OutboxMaxEntries {
		r.cfg.Logf("job %s: the outbox holds %d attempts, so the turn did not start", at.job.ID, len(d))
		return OutboxFull
	}
	at.mu.Lock()
	at.outbox = true
	at.outOpened = time.Now().UTC()
	at.mu.Unlock()
	if !r.saveOutbox(at, at.session, 0) {
		return NoOutbox
	}
	return ""
}

// NoOutbox is why a turn did not start when its place in the outbox could
// not be kept on disk.
const NoOutbox = "the runner could not keep this turn's place in its outbox on disk, so the turn did not start; check the runner's disk and send it again"

// OutboxFull is why a turn did not start when the outbox was full.
const OutboxFull = "the runner holds too many turns whose records control has not taken yet, so the turn did not start; check that the runner reaches control, then send it again"

// saveOutbox writes the attempt's entry, whole or not at all: control holds
// the record of session up to after, and lacks the bodies of the owed calls.
// forward calls it holding fwdMu. It says whether the entry is on disk.
func (r *Runner) saveOutbox(at *attempt, session string, after int64) bool {
	at.mu.Lock()
	on := at.outbox
	if session != "" {
		at.outSession = session
	}
	e := outboxEntry{Job: at.job.ID, Turn: at.job.Turn, Session: at.outSession, Attempt: at.a.ID, Number: at.a.Number,
		OwnLogin: at.a.OwnLogin, After: after, Opened: at.outOpened, Fives: at.fives}
	at.mu.Unlock()
	e.Owed = at.owedList()
	if !on || e.Session == "" {
		return true
	}
	b, err := json.Marshal(e)
	if err == nil {
		err = os.MkdirAll(r.cfg.Outbox, 0o700)
	}
	if err == nil {
		tmp := r.outboxPath(e.Attempt) + ".tmp"
		if err = os.WriteFile(tmp, b, 0o600); err == nil {
			err = os.Rename(tmp, r.outboxPath(e.Attempt))
		}
	}
	if err != nil {
		r.cfg.Logf("job %s: the turn's outbox place could not be kept on disk", e.Job)
	}
	return err == nil
}

// endOutbox is called when the attempt's work here is done: its end is
// control's, or kept for the next runner (pending.go). The entry goes when
// the turn's calls have settled and control holds them all; else the drain
// (sendOutbox) sends the rest as it is recorded.
func (r *Runner) endOutbox(ctx context.Context, at *attempt) {
	at.mu.Lock()
	on, session := at.outbox, at.outSession
	at.mu.Unlock()
	if !on {
		return
	}
	l := r.entryLock(at.a.ID)
	l.Lock()
	defer l.Unlock()
	r.drainOne(ctx, at, session, true, false)
}

// entryLock is the lock of the outbox entry of attemptID: whoever works the
// entry (the drain, a turn's flush, the attempt's own end) holds it for the
// whole pass, reading the entry from disk under it, so the entry has one
// owner at a time, and none drops it while another writes it back (Fable
// 2026-12-23: the flush and the drain each worked it with an attempt, a
// cursor and a count of their own). One lock per attempt this runner has
// seen in the outbox, for its life: a lock removed while another waits on
// it would let two in.
func (r *Runner) entryLock(attemptID string) *sync.Mutex { return &r.entryOf(attemptID).mu }

// outEntry is what the runner keeps in memory of one outbox entry: its lock
// (entryLock), and the drain's pace for it, read and written under the lock.
type outEntry struct {
	mu sync.Mutex
	// lost counts the drain's passes in a row whose batch got no answer while
	// control answered other calls (await.go): a pass while control answered
	// nothing puts it back. At recordTries the entry is passed
	// over for skip passes, twice as many each time up to outboxSkipMax, and
	// tried again: control is here and this batch does not get through (a
	// proxy's 413 to a big body), so it is not sent every pass for the
	// outbox's whole age, and no other entry waits on it. Any answer to it
	// puts the pace back. In memory only: a runner that starts tries every
	// entry at once.
	lost          lostCount
	skip, backoff int
}

// outboxSkipMax bounds how many drain passes an entry whose batch does not
// get through is passed over: an hour of passes.
const outboxSkipMax = int(time.Hour / OutboxEvery)

func (r *Runner) entryOf(attemptID string) *outEntry {
	r.entriesMu.Lock()
	defer r.entriesMu.Unlock()
	if r.entries == nil {
		r.entries = map[string]*outEntry{}
	}
	e := r.entries[attemptID]
	if e == nil {
		e = &outEntry{lost: r.newLost()}
		r.entries[attemptID] = e
	}
	return e
}

// paced says whether the drain passes over the entry this pass; called
// under its lock.
func (e *outEntry) paced() bool {
	if e.skip > 0 {
		e.skip--
		return true
	}
	return false
}

// drained notes how the drain's pass of the entry went; called under its
// lock.
func (e *outEntry) drained(took bool, v verdict) {
	if took || v == heard {
		e.lost.n, e.backoff = 0, 0
		e.lost.mark = e.lost.r.answers.Load()
		return
	}
	e.lost.note(v)
	if e.lost.over() {
		e.backoff = min(max(2*e.backoff, 1), outboxSkipMax)
		e.skip, e.lost.n = e.backoff, 0
	}
}

// historyDone tells the runner's History that the attempt's turn ended
// here, so what own replay kept of it goes (history.go).
func (r *Runner) historyDone(at *attempt) {
	if r.hist != nil && at.job.Turn != "" {
		r.hist.Done(at.job.Session, at.job.Turn)
	}
}

// drainOne sends what control lacks of the attempt's record, and takes the
// attempt out of the outbox once nothing more can come and control holds
// it all, or control refused it (its answer), or answered its batch with a
// 5xx recordTries passes in a row, or, when aged is set, it is older than
// OutboxMaxAge. Anything else, control away or the runner's own store
// unreadable, keeps it for the next pass.
//
// v is the pass as a wait for control reads it (await.go, flushSession):
// heard when control took the record or refused it, else its last batch's
// verdict; the runner's own store unreadable is unusable.
//
// own says the pass is the outbox's own: its drain, at its own pace
// (drainOutbox), or the attempt's end (endOutbox). Only such a pass counts
// a 5xx towards giving the record up, or gives it up for its age. A pass on
// behalf of another turn's wait for control (flushSession) never decides
// that this record is given up, and leaves its count as it was (review
// 2026-12-23: a flush's three tries, a few seconds of control's own 500s
// just after a restart, gave up an earlier turn's record control never got).
func (r *Runner) drainOne(ctx context.Context, at *attempt, session string, own, aged bool) (took bool, v verdict) {
	// Settled first: what was recorded before is then all in the store, and
	// the forward below sends it. A runner before this one that stopped
	// took its gateways' calls with it, so its turns read as settled here.
	settled := r.cfg.Settled == nil || r.cfg.Settled(session, at.job.Turn)
	at.mu.Lock()
	at.refused, at.fived, at.heard = false, false, unusable
	at.mu.Unlock()
	took, _ = at.forward(ctx, session, false)
	at.mu.Lock()
	refused, fived := at.refused, at.fived
	switch {
	case took || refused:
		v = heard
	default:
		v = at.heard // unusable when no batch was sent: the store failed
	}
	if fived && own {
		at.fives++
	}
	fives := at.fives
	at.mu.Unlock()
	switch {
	case refused:
		r.cfg.Logf("job %s: control refused the turn's record; it leaves the outbox", at.job.ID)
		r.dropOutbox(at.a.ID)
	case took && settled:
		r.dropOutbox(at.a.ID)
		// Control holds the turn: this store's copy of it goes, once
		// control says it lacks nothing of it.
		r.removeHeld(ctx, session, at.job.Turn)
	case !own:
		// Another turn's wait: the drain decides the rest at its pace.
	case fives >= recordTries:
		r.cfg.Logf("job %s: control failed the turn's record %d times; it leaves the outbox, and its events stay in this runner's store", at.job.ID, fives)
		r.dropOutbox(at.a.ID)
	case ctx.Err() != nil:
		// A runner that leaves decides nothing about what it did not send.
	case aged:
		r.cfg.Logf("job %s: control still lacks the turn's record %s after it entered the outbox; it leaves the outbox, and its events stay in this runner's store",
			at.job.ID, OutboxMaxAge)
		r.dropOutbox(at.a.ID)
	case fived:
		// The count is kept, so a runner that starts next goes on from it.
		at.fwdMu.Lock()
		r.saveOutbox(at, session, at.sent.after)
		at.fwdMu.Unlock()
	}
	return took, v
}

func (r *Runner) dropOutbox(attemptID string) {
	if r.cfg.Outbox != "" {
		_ = os.Remove(r.outboxPath(attemptID))
	}
}

// sendOutbox sends, until ctx ends, what control lacks of every attempt in
// the outbox that no work of this runner holds: one a runner before this
// one left (stopped mid-turn, or before the turn's calls settled), or one
// whose end control has while a call of it is still being recorded.
func (r *Runner) sendOutbox(ctx context.Context, wg *sync.WaitGroup) {
	if r.cfg.Outbox == "" {
		return
	}
	// A retiring runner stops sending with its take loops, in the middle of
	// a pass too: what it did not send stays on disk for the runner that
	// starts next.
	ctx, stop := context.WithCancel(ctx)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop()
		for {
			r.drainOutbox(ctx)
			select {
			case <-ctx.Done():
				return
			case <-r.cfg.Retire:
				return
			case <-time.After(OutboxEvery):
			}
		}
	}()
	go func() {
		select {
		case <-ctx.Done():
		case <-r.cfg.Retire:
			stop()
		}
	}()
}

// drainOutbox is one pass of sendOutbox. An entry no work of this runner
// holds and no kept end covers is done here: a runner before this one
// stopped (mid-turn, or before the turn's calls settled), or this one's
// work ended while a call of it was still being recorded.
func (r *Runner) drainOutbox(ctx context.Context) {
	entries, _ := os.ReadDir(r.cfg.Outbox)
	for _, d := range entries {
		// Retire is read here, in the sender's own goroutine, not only
		// through ctx: ctx is cancelled by a second goroutine, which may not
		// have run yet when a held batch returns, so the pass sent one more
		// (TestOutboxSenderStopsMidPassWhenTheRunnerRetires, 1 in 300 runs
		// under -race, 2026-12-12).
		if ctx.Err() != nil || r.retiring() {
			return
		}
		id, ok := strings.CutSuffix(d.Name(), ".json")
		if !ok {
			continue
		}
		// An attempt this runner works on sends its own record; a kept end
		// sends it with the end (pending.go).
		if r.working(id) {
			continue
		}
		if _, err := os.Stat(r.keptPath(id)); r.cfg.Finishes != "" && err == nil {
			continue
		}
		// An entry a turn's flush works now is the flush's: the drain
		// comes back to it on its next pass.
		oe := r.entryOf(id)
		if !oe.mu.TryLock() {
			continue
		}
		if e, ok := r.readEntry(d); ok && !oe.paced() {
			oe.drained(r.drainOne(ctx, r.entryAttempt(e), e.Session, true, time.Since(e.Opened) > OutboxMaxAge))
		}
		oe.mu.Unlock()
	}
	r.reclaim()
}

// readEntry reads the outbox entry of d, saying whether it could.
func (r *Runner) readEntry(d os.DirEntry) (outboxEntry, bool) {
	id, _ := strings.CutSuffix(d.Name(), ".json")
	b, err := os.ReadFile(r.outboxPath(id))
	var e outboxEntry
	if err != nil || json.Unmarshal(b, &e) != nil || e.Attempt != id {
		r.cfg.Logf("outbox.unreadable file=%s", d.Name())
		return e, false
	}
	if e.Opened.IsZero() {
		// An entry of 0.6.11 slice 4 has no time: its file's is the
		// latest the attempt can have entered.
		if fi, err := d.Info(); err == nil {
			e.Opened = fi.ModTime()
		}
	}
	return e, true
}

// entryAttempt is the attempt an entry names, as the drain sends it: no
// work of this runner holds it.
func (r *Runner) entryAttempt(e outboxEntry) *attempt {
	at := &attempt{r: r, job: queue.Job{ID: e.Job, Kind: queue.KindTurn, Turn: e.Turn, Session: e.Session},
		session: e.Session, outbox: true, outSession: e.Session, outOpened: e.Opened, fives: e.Fives,
		cancel: make(chan struct{}), stale: make(chan struct{})}
	at.a.ID, at.a.Number, at.a.OwnLogin = e.Attempt, e.Number, e.OwnLogin
	at.sent.after = e.After
	for _, x := range e.Owed {
		if at.sent.owed == nil {
			at.sent.owed = map[string]owe{}
		}
		at.sent.owed[x] = owe{Call: true, Reply: true}
	}
	return at
}

// flushSession sends control what it lacks of session's earlier turns, before
// a turn of the session reads them from control (history.go): every outbox
// entry of the session but the attempt's own, self's. It says whether control
// took all of them; a turn that reads its history from control does not
// start when it did not (FlushFailed). Each entry waits for control by the
// runner's one rule (await), as self's history reads do: a turn set
// up while control restarts starts once control is back, and one stopped
// meanwhile ends as its stop asks (the caller's setupStopped). Its passes
// are not the outbox's own (drainOne): however its wait ends, an entry
// control did not take stays for the drain, with the count it had.
func (r *Runner) flushSession(ctx context.Context, session string, self *attempt) bool {
	if r.cfg.Outbox == "" || session == "" {
		return true
	}
	entries, err := os.ReadDir(r.cfg.Outbox)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		// What it holds of the session cannot be known.
		return false
	}
	all := true
	for _, d := range entries {
		id, ok := strings.CutSuffix(d.Name(), ".json")
		if !ok || id == self.a.ID {
			continue
		}
		e, ok := r.readEntry(d)
		if !ok || e.Session != session {
			// An entry that cannot be read names no session: it holds
			// nothing a turn could be read from.
			continue
		}
		took, said := false, false
		end := self.await(ctx, forSetup, func(call context.Context) verdict {
			// Each try owns the entry for its pass, and reads it afresh: the
			// drain may have sent some of it, or taken it out, meanwhile.
			l := r.entryLock(id)
			l.Lock()
			defer l.Unlock()
			at := r.liveAttempt(id)
			if at == nil {
				if _, err := os.Stat(r.outboxPath(id)); errors.Is(err, fs.ErrNotExist) {
					// Gone: control holds it, or the drain gave it up on
					// control's own answer. Nothing more of it to send.
					took = true
					return heard
				}
				e, ok := r.readEntry(d)
				if !ok {
					return unusable
				}
				at = r.entryAttempt(e)
			}
			var v verdict
			at.mu.Lock()
			at.tooLarge, at.noRoom = false, false
			at.mu.Unlock()
			took, v = r.drainOne(call, at, e.Session, false, false)
			at.mu.Lock()
			tooLarge, noRoom := at.tooLarge, at.noRoom
			at.mu.Unlock()
			self.mu.Lock()
			// The last try's reason stands: the one the flush ended on.
			self.flushTooLarge, self.flushNoRoom = tooLarge, noRoom && !took
			self.mu.Unlock()
			if v == noAnswer && !said {
				said = true
				r.cfg.Logf("outbox.flush_waits job=%s session=%s", self.job.ID, session)
			}
			return v
		})
		if !took {
			all = false
		}
		switch end {
		case awaitUnreached:
			// Control is here and this entry does not get through: the turn
			// fails (FlushFailed), and the entry stays for the drain.
			r.cfg.Logf("outbox.flush_unreached job=%s session=%s", self.job.ID, session)
		case awaitHeard, awaitUnusable:
		default:
			return false // stopped: the caller ends the turn as the stop asks
		}
	}
	return all
}

// FlushFailed is why a turn did not start when control did not take what
// this runner held of the session's earlier turns.
const FlushFailed = "control does not hold all of this session's earlier turns yet, and this runner could not send them, so the turn did not start; check that the runner reaches control, then send it again"

// FlushNoRoom is why a turn did not start when control had no room for an
// event of the session's earlier turns sent in parts (jobs/eventjoin.go):
// other turns' large events held it.
const FlushNoRoom = "control is taking other large events now and had no room for one of this session's earlier turns, so the turn did not start; send it again in a few minutes"

// FlushTooLarge is why a turn did not start when a proxy before control
// refused what this runner held of the session's earlier turns as larger
// than its body limit, even one part alone (send).
const FlushTooLarge = "this session's earlier turns could not be sent to control: a proxy before control refused them as larger than its body limit, so the turn did not start; raise that proxy's limit (nginx: client_max_body_size), then send it again"

// liveAttempt is the attempt id this runner works on now, or nil.
func (r *Runner) liveAttempt(attemptID string) *attempt {
	r.attemptsMu.Lock()
	defer r.attemptsMu.Unlock()
	for _, at := range r.attempts {
		if at.a.ID == attemptID {
			return at
		}
	}
	return nil
}

// working says this runner holds the attempt id now.
func (r *Runner) working(attemptID string) bool {
	r.attemptsMu.Lock()
	defer r.attemptsMu.Unlock()
	for _, at := range r.attempts {
		if at.a.ID == attemptID {
			return true
		}
	}
	return false
}

// retiring reports, without waiting, whether the runner was told to retire.
func (r *Runner) retiring() bool {
	select {
	case <-r.cfg.Retire:
		return true
	default:
		return false
	}
}
