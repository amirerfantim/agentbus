package runner

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/workspace"
)

// bodyLimit is a proxy before control with a body limit, as nginx's
// client_max_body_size: a body over limit bytes is answered 413 in the
// proxy's own words (no mark of control's), for good. refused counts those.
type bodyLimit struct {
	limit   int64
	next    http.Handler
	refused atomic.Int32
}

func (p *bodyLimit) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength > p.limit {
		p.refused.Add(1)
		io.Copy(io.Discard, r.Body)
		http.Error(w, "413 Request Entity Too Large", http.StatusRequestEntityTooLarge)
		return
	}
	p.next.ServeHTTP(w, r)
}

// A record too big for a proxy's body limit in one batch goes in batches
// half the size, down to what the proxy lets through, and control gets every
// event of it. The size that went through is kept: the next batches go at
// it, with no more refusals. (Before: the proxy's 413 was no answer for
// good, and the record never left the outbox.)
func TestRecordBatchesHalveUnderAProxysLimit(t *testing.T) {
	control := &fakeControl{events: map[string]bool{}}
	proxy := &bodyLimit{limit: 64 << 10, next: control}
	r, at := endWorld(t, proxy)
	fill := strings.Repeat("x", 20<<10)
	for i := range 20 { // 400 KiB, in one batch of MaxRecordBatch
		recordOf(t, r, "n"+strconv.Itoa(i), fill)
	}
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	control.mu.Lock()
	n := len(control.events)
	control.mu.Unlock()
	if n != 22 { // the run's start and end, and the 20
		t.Fatalf("control holds %d events of the turn, want 22", n)
	}
	if c := r.batchCap(); c > 64<<10 {
		t.Fatalf("batches hold up to %d bytes after the proxy's 413s, want at most 64 KiB", c)
	}
	refused := proxy.refused.Load()
	for i := range 20 {
		recordOf(t, r, "again"+strconv.Itoa(i), fill)
	}
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the rest of the record")
	}
	if n := proxy.refused.Load(); n != refused {
		t.Fatalf("the proxy refused %d more batches once the size was known", n-refused)
	}
}

// An event whose one part is too big for the proxy (a limit under one part
// of jobs.PartSize, in base64) is not sent for ever in a loop, and not given
// up: the forward ends without control's answer, the event stays in the
// runner's store and its attempt in the outbox. A part is the smallest
// thing a record batch holds; every event bigger than the proxy's limit and
// at least one part goes in parts (TestAnEventTooBigForTheProxyGoesInParts).
func TestAPartTooBigForTheProxyStays(t *testing.T) {
	control := newPieceControl()
	proxy := &bodyLimit{limit: 64 << 10, next: control}
	r, at := endWorld(t, proxy)
	recordOf(t, r, "big", strings.Repeat("x", 300<<10))
	took, answered := at.forward(context.Background(), "s1", false)
	if took || answered {
		t.Fatalf("the forward said took=%v answered=%v, want neither", took, answered)
	}
	if n := proxy.refused.Load(); n > 32 {
		t.Fatalf("the proxy refused %d batches: the halving does not end", n)
	}
	if d, _ := os.ReadDir(r.cfg.Outbox); len(d) != 1 {
		t.Fatalf("%d attempts in the outbox, want the turn's", len(d))
	}
}

// recordOf adds an event of turn t_1 to r's record, with fill in it.
func recordOf(t *testing.T, r *Runner, id, fill string) {
	t.Helper()
	e := event.Event{ID: id, Kind: event.ModelResponded, Time: time.Now().UTC(), Session: "s1", Turn: "t_1", Error: fill}
	if _, _, err := r.cfg.Store.Append(e); err != nil {
		t.Fatal(err)
	}
}

// finishTaker is control that takes record batches and keeps every finish it
// takes, behind p.
type finishTaker struct {
	mu     sync.Mutex
	bodies [][]byte
	record *fakeControl
}

func (c *finishTaker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	markControl(w)
	switch {
	case strings.HasSuffix(r.URL.Path, "/record"):
		c.record.ServeHTTP(w, r)
	case strings.HasSuffix(r.URL.Path, "/finish"):
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.bodies = append(c.bodies, b)
		c.mu.Unlock()
		json.NewEncoder(w).Encode(queue.Job{})
	case strings.HasSuffix(r.URL.Path, "/events"):
		json.NewEncoder(w).Encode(jobs.EventBatchAck{})
	default:
		w.Write([]byte(`{}`))
	}
}

// A finish too big for a proxy's body limit goes small at once, its
// changes cut down and marked as left out, and the turn ends as it ended:
// not after the attempt's lease, as lost.
func TestAFinishTooBigForAProxyGoesSmall(t *testing.T) {
	control := &finishTaker{record: &fakeControl{events: map[string]bool{}}}
	proxy := &bodyLimit{limit: 512 << 10, next: control}
	r, at := endWorld(t, proxy)
	r.lease = 30 * time.Second
	c := workspace.Changes{Kind: workspace.KindSnapshot, Files: []workspace.Change{}}
	for i := range 40 {
		d := strings.Repeat("+a line of the file\n", 1500) // 30 KB each
		c.Files = append(c.Files, workspace.Change{Path: "f" + strconv.Itoa(i) + ".txt", Change: "added", Diff: &d})
	}
	c.Count = len(c.Files)
	f := queue.Finish{Status: queue.Finished, Session: "s1", Result: mustJSON(queue.Result{State: "finished", Changes: &c})}
	at.finish(context.Background(), f)
	control.mu.Lock()
	defer control.mu.Unlock()
	if len(control.bodies) != 1 {
		t.Fatalf("control took %d finishes, want 1 (the proxy refused %d)", len(control.bodies), proxy.refused.Load())
	}
	if n := proxy.refused.Load(); n != 1 {
		t.Fatalf("the proxy refused %d finishes, want the whole one only", n)
	}
	var got jobs.FinishCall
	if err := json.Unmarshal(control.bodies[0], &got); err != nil {
		t.Fatal(err)
	}
	res, _ := queue.ReadResult(got.Result)
	if got.Status != queue.Finished || res.State != "finished" || res.Changes == nil || res.Changes.Count != 40 || !res.Changes.DiffsCut {
		t.Fatalf("the finish control took: %s %+v; want finished, its 40 changes counted and their diffs cut", got.Status, res.Changes)
	}
	if _, err := os.Stat(r.keptPath("att_1")); err == nil {
		t.Fatal("the end is still kept after control took the finish")
	}
}

// smallFinish changes nothing of the finish it cuts down.
func TestSmallFinishLeavesTheWholeOne(t *testing.T) {
	d := strings.Repeat("+x\n", 200<<10)
	c := workspace.Changes{Kind: workspace.KindSnapshot, Files: []workspace.Change{{Path: "a", Change: "added", Diff: &d}}, Count: 1}
	f := queue.Finish{Status: queue.Finished, Result: mustJSON(queue.Result{State: "finished", Changes: &c})}
	whole := string(f.Result)
	s := smallFinish(f)
	if string(f.Result) != whole || c.Files[0].Diff == nil {
		t.Fatal("smallFinish changed the whole finish")
	}
	if len(s.Result) > smallFinishBody {
		t.Fatalf("the small finish's result is %d bytes", len(s.Result))
	}
}

// bigChangesFinish is a finished turn's end whose changes' diffs, 1.2 MB in
// all, make a whole finish over 512 KiB.
func bigChangesFinish() queue.Finish {
	c := workspace.Changes{Kind: workspace.KindSnapshot, Files: []workspace.Change{}}
	for i := range 40 {
		d := strings.Repeat("+a line of the file\n", 1500)
		c.Files = append(c.Files, workspace.Change{Path: "f" + strconv.Itoa(i) + ".txt", Change: "added", Diff: &d})
	}
	c.Count = len(c.Files)
	return queue.Finish{Status: queue.Finished, Session: "s1", Result: mustJSON(queue.Result{State: "finished", Changes: &c})}
}

// oneFinish is control as it keeps an attempt's finish: the first it takes
// stays, the same one again is taken again, and another is refused with a
// conflict (queue.ErrFinishConflict, 409). lose, while it says so, takes a
// finish and loses the answer to it on the way back.
type oneFinish struct {
	mu       sync.Mutex
	kept     []byte
	conflict int
	lose     func(body []byte) bool
	record   *fakeControl
}

func (c *oneFinish) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/finish") {
		(&finishTaker{record: c.record}).ServeHTTP(w, r)
		return
	}
	b, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	if c.kept == nil {
		c.kept = b
	}
	same := string(b) == string(c.kept)
	if !same {
		c.conflict++
	}
	lose := c.lose != nil && c.lose(b)
	c.mu.Unlock()
	if lose {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
			}
		}
		return
	}
	markControl(w)
	if !same {
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(`{"error":"this attempt already finished with another result"}`))
		return
	}
	json.NewEncoder(w).Encode(queue.Job{})
}

// A small finish sent after a whole one that arrived, its answer lost on the
// way back every time: control refuses the small one (409), the whole one
// stands, and the runner takes the refusal as control's answer.
func TestASmallFinishAfterAWholeOneThatArrived(t *testing.T) {
	whole := bigChangesFinish()
	control := &oneFinish{record: &fakeControl{events: map[string]bool{}},
		lose: func(b []byte) bool { return len(b) > smallFinishBody }}
	r, at := endWorld(t, control)
	r.lease = 30 * time.Second
	at.finish(context.Background(), whole)
	control.mu.Lock()
	defer control.mu.Unlock()
	var kept jobs.FinishCall
	if err := json.Unmarshal(control.kept, &kept); err != nil {
		t.Fatal(err)
	}
	if res, _ := queue.ReadResult(kept.Result); res.Changes == nil || res.Changes.DiffsCut || res.Changes.Files[0].Diff == nil {
		t.Fatalf("the finish control keeps is not the whole one: %+v", res.Changes)
	}
	if control.conflict != 1 {
		t.Fatalf("control refused %d other finishes, want the small one", control.conflict)
	}
	if _, err := os.Stat(r.keptPath("att_1")); err == nil {
		t.Fatal("the end is still kept after control answered its finish")
	}
}

// A whole finish that does not get through for the attempt's lease (a
// proxy's 502, never control's) while control answers the runner's other
// calls ends unreached, and the small one follows and is taken.
func TestAWholeFinishUnreachedThenTheSmallOne(t *testing.T) {
	control := &finishTaker{record: &fakeControl{events: map[string]bool{}}}
	var refused atomic.Int32
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/finish") && r.ContentLength > smallFinishBody {
			refused.Add(1)
			io.Copy(io.Discard, r.Body)
			http.Error(w, "502 Bad Gateway", http.StatusBadGateway)
			return
		}
		control.ServeHTTP(w, r)
	})
	r, at := endWorld(t, proxy)
	r.lease = 30 * time.Second
	at.finish(context.Background(), bigChangesFinish())
	if n := refused.Load(); n != triesInALease {
		t.Fatalf("the whole finish was tried %d times, want %d", n, triesInALease)
	}
	control.mu.Lock()
	defer control.mu.Unlock()
	if len(control.bodies) != 1 {
		t.Fatalf("control took %d finishes, want the small one", len(control.bodies))
	}
	var got jobs.FinishCall
	_ = json.Unmarshal(control.bodies[0], &got)
	if res, _ := queue.ReadResult(got.Result); res.Changes == nil || !res.Changes.DiffsCut || res.Changes.Count != 40 {
		t.Fatalf("the finish control took: %+v", res.Changes)
	}
}
