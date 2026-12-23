package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// The tests here hold the rule of await.go for each kind of wait: when only
// one call does not get through, while control answers the runner's other
// calls, the wait ends by recordTries and the caller ends with its own
// reason. (2026-12-23: a proxy that answered every record batch 503 held a
// turn's end for ever, its heartbeats answered; TestARunControlSawStartEndsThere
// in cmd/agentbus.) Control away, its other calls not answered either, is
// waited out (await_test.go, the restart tests).

// oneCallFails is control behind a proxy that answers one route 503 in its
// own words (no mark of control's), while every other call reaches control.
// fails counts the calls the proxy refused; finishes the finishes control
// took.
type oneCallFails struct {
	suffix          string
	fails, finishes atomic.Int32
	record          *fakeControl
}

func newOneCallFails(suffix string) *oneCallFails {
	return &oneCallFails{suffix: suffix, record: &fakeControl{events: map[string]bool{}}}
}

func (c *oneCallFails) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, c.suffix) {
		c.fails.Add(1)
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return
	}
	markControl(w)
	switch {
	case strings.HasSuffix(r.URL.Path, "/record"):
		c.record.ServeHTTP(w, r)
	case strings.HasSuffix(r.URL.Path, "/finish"):
		c.finishes.Add(1)
		json.NewEncoder(w).Encode(queue.Job{})
	case strings.HasSuffix(r.URL.Path, "/events"):
		json.NewEncoder(w).Encode(jobs.EventBatchAck{})
	default:
		w.Write([]byte(`{}`))
	}
}

// beating is a clock for r's waits that, each time a wait between tries
// begins, has control answer another call of r's (its runner heartbeat), as
// the attempt's heartbeats do while a call does not get through.
func beating(r *Runner) func(time.Duration) <-chan time.Time {
	return func(time.Duration) <-chan time.Time {
		_, _ = call(context.Background(), r.client(), r.cfg.Queue+"/api/v0/runner/heartbeat", r.token, jobs.RunnerBeat{}, nil)
		c := make(chan time.Time, 1)
		c <- time.Time{}
		return c
	}
}

// A setup's read of control's record that does not get through, while
// control answers the runner's other calls, ends after recordTries with the
// read failed: the turn fails its setup with that reason.
func TestASetupReadThatDoesNotGetThroughEnds(t *testing.T) {
	c := newOneCallFails("/read")
	r, at := readWorld(t, c)
	r.clock = beating(r)
	if err := readOnce(r, at); !errors.Is(err, ErrControlRead) {
		t.Fatalf("the read answered %v, want ErrControlRead", err)
	}
	if n := c.fails.Load(); n < recordTries {
		t.Fatalf("the read was tried %d times, want %d", n, recordTries)
	}
}

// A flush of the session's earlier turns that does not get through, while
// control answers the runner's other calls, fails the flush (FlushFailed),
// and the earlier turn's entry stays in the outbox with its count.
func TestAFlushThatDoesNotGetThroughFails(t *testing.T) {
	c := newOneCallFails("/record")
	w, r, self := flushWorld(t, c)
	r.clock = beating(r)
	if r.flushSession(context.Background(), "s1", self) {
		t.Fatal("the flush said control took the session")
	}
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox after the flush, want the earlier turn's", n)
	}
	if n := entryFives(t, w); n != 0 {
		t.Fatalf("the earlier turn's count is %d, want 0: no answer of control's gives a record up", n)
	}
}

// endWorld is a runner whose turn t_1 of session s1 has run and is ending,
// with its record in the runner's store and in the outbox, reaching control
// through c.
func endWorld(t *testing.T, c http.Handler) (*Runner, *attempt) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	now, exit := time.Now().UTC(), 0
	for _, e := range []event.Event{
		{ID: "evt_r1", Kind: event.RunStarted, Hold: "hold_1"},
		{ID: "evt_r2", Kind: event.RunEnded, Hold: "hold_1", ExitCode: &exit},
	} {
		e.Time, e.Session, e.Turn = now, "s1", "t_1"
		if _, _, err := st.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(c)
	t.Cleanup(srv.Close)
	r := &Runner{cfg: Config{Queue: srv.URL, Store: st, Forward: true, Finishes: t.TempDir(), Outbox: t.TempDir(), Logf: t.Logf, HTTP: srv.Client()},
		token: "tok", heartbeat: time.Hour, attempts: map[string]*attempt{}}
	r.clock = beating(r)
	at := ownAttempt(r)
	r.registerAttempt(at)
	if why := r.openOutbox(at); why != "" {
		t.Fatal(why)
	}
	at.event("note", map[string]string{"what": "one event of the attempt's own"})
	return r, at
}

// A turn's end where only one call does not get through, while control
// answers the runner's other calls, never holds the end for ever:
//   - the turn's record, or the attempt's events: the finish goes, and the
//     record stays in the outbox, never given up by this;
//   - the finish itself, or the end's heartbeat: the end is kept on disk, and
//     control ends the attempt by its lease once its heartbeats stop.
func TestATurnsEndWithOneCallThatDoesNotGetThrough(t *testing.T) {
	for _, c := range []struct {
		name, suffix string
		finished     bool
	}{
		{"the record", "/record", true},
		{"the attempt's events", "/events", true},
		{"the finish", "/finish", false},
		{"the end's heartbeat", "/attempts/att_1/heartbeat", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			control := newOneCallFails(c.suffix)
			r, at := endWorld(t, control)
			at.finish(context.Background(), queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
			if n := control.fails.Load(); n < recordTries {
				t.Fatalf("the call was tried %d times, want at least %d", n, recordTries)
			}
			_, err := os.Stat(r.keptPath("att_1"))
			if c.finished {
				if n := control.finishes.Load(); n != 1 {
					t.Fatalf("control took %d finishes, want 1", n)
				}
				if err == nil {
					t.Fatal("the end is still kept after control took the finish")
				}
				// The record control did not get stays in the outbox.
				r.endOutbox(context.Background(), at)
				if d, _ := os.ReadDir(r.cfg.Outbox); c.suffix == "/record" && len(d) != 1 {
					t.Fatalf("%d attempts in the outbox, want the turn's, its record not sent", len(d))
				}
				return
			}
			if n := control.finishes.Load(); n != 0 {
				t.Fatalf("control took %d finishes, want none", n)
			}
			if err != nil {
				t.Fatalf("the end is not kept on disk: %v", err)
			}
		})
	}
}

// A start that does not get through, while control answers the runner's
// other calls, ends: the job is dropped, and control queues it again when its
// lease runs out.
func TestAStartThatDoesNotGetThroughEnds(t *testing.T) {
	c := newOneCallFails("/start")
	srv := httptest.NewServer(c)
	defer srv.Close()
	r := &Runner{cfg: Config{Queue: srv.URL, Logf: t.Logf, HTTP: srv.Client()}, token: "tok"}
	r.clock = beating(r)
	r.work(context.Background(), queue.Job{ID: "job_1", Kind: queue.KindTurn}, queue.Attempt{ID: "att_1", Number: 1})
	if n := c.fails.Load(); n != triesInALease {
		t.Fatalf("the start was tried %d times, want %d: for the attempt's lease (forStart)", n, triesInALease)
	}
}

// triesInALease is how many times a call that does not get through while
// control answers the runner's other calls is tried for a lease of 30 s
// (jobs.Lease): a second apart, then twice that up to FinishRetry, so the
// waits between tries add up to 1+2+4+5+5+5+5+5 = 32 s, past the lease,
// after eight waits; the ninth try ends it (lostCount.over).
const triesInALease = 9

// A record batch that never gets through (a proxy's 413 to its size), while
// control answers the runner's other calls, is not sent every pass of the
// drain for the outbox's whole age: after recordTries passes it is passed
// over, twice as many passes each time, and it stays in the outbox. Another
// turn's entry does not wait behind it.
func TestTheDrainPacesABatchThatDoesNotGetThrough(t *testing.T) {
	w := newOutboxWorld(t)
	w.stopped(t)
	// Another turn's entry, which control takes.
	other := w.awayRunner(t)
	at2 := ownAttempt(other)
	at2.job.ID, at2.job.Turn, at2.a.ID = "job_2", "t_2", "att_2"
	other.registerAttempt(at2)
	if why := other.openOutbox(at2); why != "" {
		t.Fatal(why)
	}
	if _, _, err := w.st.Append(event.Event{ID: "call-2", Kind: event.ModelResponded, Exchange: "x-call-2", Time: w.now, Session: "s1", Turn: "t_2"}); err != nil {
		t.Fatal(err)
	}
	c := newOneCallFails("/attempts/att_1/record")
	r := w.runner(t, c, nil)
	const passes = 60
	for pass := range passes {
		r.drainOutbox(context.Background())
		if pass == 0 {
			if _, err := os.Stat(r.outboxPath("att_2")); err == nil {
				t.Fatal("the other turn's entry waited behind the batch that does not get through")
			}
		}
		beating(r)(0) // the runner's other calls answered between passes
	}
	if n := c.fails.Load(); n > passes/3 {
		t.Fatalf("the batch that does not get through was sent %d times in %d passes", n, passes)
	}
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox, want the one whose batch does not get through", n)
	}
}

// flaky is oneCallFails that lets its route through after its first fails
// calls.
type flaky struct {
	*oneCallFails
	first int32
}

func (f *flaky) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, f.suffix) && f.fails.Load() >= f.first {
		f.suffix = "\x00" // through from now on
	}
	f.oneCallFails.ServeHTTP(w, r)
}

// A finish a proxy refuses for longer than recordTries tries, while control
// answers the runner's other calls, and then lets through, ends the turn as it
// ended: the finish is tried for at least the attempt's lease before the end
// is left to control's lease (forOutcome), so a proxy with one bad backend
// does not tell a turn that finished well as lost.
func TestAFinishRefusedForAWhileGoesThrough(t *testing.T) {
	for _, suffix := range []string{"/finish", "/attempts/att_1/heartbeat"} {
		t.Run(suffix, func(t *testing.T) {
			control := &flaky{oneCallFails: newOneCallFails(suffix), first: 2 * recordTries}
			r, at := endWorld(t, control)
			r.lease = 30 * time.Second
			at.finish(context.Background(), queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
			if n := control.fails.Load(); n != 2*recordTries {
				t.Fatalf("the proxy refused %d calls, want %d", n, 2*recordTries)
			}
			if n := control.finishes.Load(); n != 1 {
				t.Fatalf("control took %d finishes, want 1", n)
			}
			if _, err := os.Stat(r.keptPath("att_1")); err == nil {
				t.Fatal("the end is still kept after control took the finish")
			}
		})
	}
}

// A count of tries that did not get through is of tries in a row while
// control was here: a try during which control answered nothing at all puts
// it back, so single failures spread over a wait with control away in
// between never add up to an end.
func TestTheCountIsOfTriesInARowWhileControlIsHere(t *testing.T) {
	control := &flaky{oneCallFails: newOneCallFails("/read"), first: 4 * recordTries}
	r, at := readWorld(t, control)
	beat, waits := beating(r), 0
	r.clock = func(d time.Duration) <-chan time.Time {
		// Control answers the runner's other calls on every other wait only:
		// away in between.
		if waits++; waits%2 == 1 {
			return beat(d)
		}
		return noWait(d)
	}
	if err := readOnce(r, at); err != nil {
		t.Fatalf("the read answered %v; want it read once the proxy let it through", err)
	}
	if n := control.fails.Load(); n != 4*recordTries {
		t.Fatalf("the proxy refused %d reads, want %d", n, 4*recordTries)
	}
}

// busyControl is oneCallFails whose route control itself answers 500, with
// its mark, for its first calls: control is here and its database is busy.
// A start it then takes comes with the person's stop, so the job ends with
// one finish and no agent.
type busyControl struct {
	*oneCallFails
	first int32
}

func (c *busyControl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, c.suffix) {
		if c.fails.Load() < c.first {
			c.fails.Add(1)
			markControl(w)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error":"busy"}`))
			return
		}
		if c.suffix == "/start" {
			markControl(w)
			json.NewEncoder(w).Encode(jobs.AttemptStarted{Attempt: queue.Attempt{ID: "att_1", Number: 1}, Cancel: true})
			return
		}
		r.URL.Path += "/" // through: oneCallFails refuses the exact route
		if c.suffix == "/finish" {
			c.finishes.Add(1)
		}
	}
	c.oneCallFails.ServeHTTP(w, r)
}

// Control's own 5xx for some seconds, as when its database is busy, loses no
// turn: a start and a turn's end are tried for at least the attempt's lease,
// as a call that does not get through is. (Fable, 2026-12-23: three in about
// 3 s dropped a start control had made running, and left a finished turn to
// end as lost.) One that never gets better still ends the wait.
func TestControlsOwnFailuresForAWhileLoseNoTurn(t *testing.T) {
	for _, suffix := range []string{"/start", "/attempts/att_1/heartbeat", "/finish"} {
		run := func(t *testing.T, first int32) (*busyControl, *Runner) {
			control := &busyControl{oneCallFails: newOneCallFails(suffix), first: first}
			r, at := endWorld(t, control)
			r.lease, r.clock = 30*time.Second, noWait
			if suffix == "/start" {
				r.work(context.Background(), queue.Job{ID: "job_1", Kind: queue.KindTurn}, queue.Attempt{ID: "att_1", Number: 1})
			} else {
				at.finish(context.Background(), queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
			}
			return control, r
		}
		t.Run(suffix, func(t *testing.T) {
			control, r := run(t, 2*recordTries)
			if n := control.fails.Load(); n != 2*recordTries {
				t.Fatalf("control failed %d calls, want %d", n, 2*recordTries)
			}
			if n := control.finishes.Load(); n != 1 {
				t.Fatalf("control took %d finishes, want 1", n)
			}
			if _, err := os.Stat(r.keptPath("att_1")); err == nil {
				t.Fatal("the end is still kept after control took the finish")
			}
		})
		t.Run(suffix+" for good", func(t *testing.T) {
			control, _ := run(t, 1<<30)
			if n := control.finishes.Load(); n != 0 {
				t.Fatalf("control took %d finishes, want none", n)
			}
			// A lease of tries; the finish then goes small, for recordTries
			// more (smallFinish), and is refused the same way.
			want := int32(triesInALease)
			if suffix == "/finish" {
				want += recordTries
			}
			if n := control.fails.Load(); n != want {
				t.Fatalf("the call was tried %d times, want %d", n, want)
			}
		})
	}
}
