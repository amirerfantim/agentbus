package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/staysup/agentbus/body"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
)

// pieceControl is control's record route as protocol 19 has it, in short:
// events stored once by id, in the order they come, and an event in parts
// (EventPiece) joined in order and stored once whole, its hash answered in
// Held; while not whole, the part it needs next in Next. forget drops every
// join, as a control that restarts does; hangUp, while set, answers no
// record call at all. noRoom starts no join: it takes none of an event's
// parts. loseWhole answers a whole event 500 and forgets it, as a control
// that failed to store it and lost it (a restart, or f094287c's join).
type pieceControl struct {
	mu     sync.Mutex
	order  []string
	data   map[string][]byte
	joins  map[string][]byte
	next   map[string]int
	bodies [][]byte
	pieces int // record calls that carried parts of an event
	// bodyBatches counts the bodies control took.
	bodyBatches int
	forget      func(pieces int) bool
	hangUp      func(pieces int) bool
	stopped     bool
	noRoom      bool
	loseWhole   bool
	wholes      int // events whose last part control got
	finishes    int
}

func newPieceControl() *pieceControl {
	return &pieceControl{data: map[string][]byte{}, joins: map[string][]byte{}, next: map[string]int{}}
}

func (c *pieceControl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/record") {
		markControl(w)
		switch {
		case strings.HasSuffix(r.URL.Path, "/finish"):
			c.mu.Lock()
			c.finishes++
			c.mu.Unlock()
			json.NewEncoder(w).Encode(map[string]any{})
		case strings.HasSuffix(r.URL.Path, "/events"):
			json.NewEncoder(w).Encode(jobs.EventBatchAck{})
		default:
			w.Write([]byte(`{}`))
		}
		return
	}
	body, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	defer c.mu.Unlock()
	var b jobs.RecordBatch
	if json.Unmarshal(body, &b) != nil {
		markControl(w)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if b.EventPiece != "" {
		c.pieces++
		if c.hangUp != nil && c.hangUp(c.pieces) {
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					conn.Close()
				}
			}
			return
		}
		if c.forget != nil && c.forget(c.pieces) {
			c.joins, c.next = map[string][]byte{}, map[string]int{}
		}
	}
	c.bodies = append(c.bodies, body)
	var ack jobs.RecordAck
	// A body's pieces: held once whole (all of this test's are one part).
	for _, p := range b.Parts {
		if p.Count == 1 {
			ack.Held = append(ack.Held, p.Hash)
		}
	}
	c.bodyBatches += len(b.Bodies)
	if h := b.EventPiece; h != "" && c.noRoom && c.next[h] == 0 {
		markControl(w)
		json.NewEncoder(w).Encode(jobs.RecordAck{Next: map[string]int{h: 0}})
		return
	}
	if h := b.EventPiece; h != "" {
		for _, p := range b.EventParts {
			if p.Index != c.next[h] {
				continue
			}
			c.joins[h] = append(c.joins[h], p.Bytes...)
			c.next[h]++
			if c.next[h] == p.Count {
				whole := c.joins[h]
				delete(c.joins, h)
				delete(c.next, h)
				c.wholes++
				if c.loseWhole {
					markControl(w)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				sum := sha256.Sum256(whole)
				if hex.EncodeToString(sum[:]) != h {
					markControl(w)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				b.Events = []json.RawMessage{whole}
				ack.Held = []string{h}
				break
			}
		}
		if ack.Held == nil {
			ack.Next = map[string]int{h: c.next[h]}
		}
	}
	for _, raw := range b.Events {
		var e struct{ ID string }
		json.Unmarshal(raw, &e)
		if _, ok := c.data[e.ID]; !ok {
			c.order = append(c.order, e.ID)
			c.data[e.ID] = raw
			ack.Stored++
		}
	}
	markControl(w)
	json.NewEncoder(w).Encode(ack)
}

func (c *pieceControl) ids() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.order...)
}

// pieceWorld is endWorld's runner under a control of protocol 19, with the
// turn's events e1, a big one of about big bytes, e2. With small set, its
// batches hold 256 KiB, so an event of 700 KiB takes the path one over
// MaxRecordBatch takes, and the test stays quick (a 3 MB one goes across
// processes, TestXProcBigEventsReachControl).
func pieceWorld(t *testing.T, c http.Handler, big int, small bool) (*Runner, *attempt, string) {
	t.Helper()
	r, at := endWorld(t, c)
	if small {
		r.batch.Refused(512 << 10)
	}
	recordOf(t, r, "e1", "small")
	bigFill := strings.Repeat("a long tool output <&> ", big/23)
	recordOf(t, r, "big", bigFill)
	recordOf(t, r, "e2", "small")
	return r, at, bigFill
}

func wantOrder(t *testing.T, c *pieceControl, want ...string) {
	t.Helper()
	if got := strings.Join(c.ids(), " "); got != strings.Join(want, " ") {
		t.Fatalf("control holds %q, want %q", got, strings.Join(want, " "))
	}
}

// bigWhole says control holds the big event whole, its fill byte for byte,
// and that it came in parts.
func bigWhole(t *testing.T, c *pieceControl, fill string) {
	t.Helper()
	c.mu.Lock()
	raw, pieces := c.data["big"], c.pieces
	c.mu.Unlock()
	if pieces < 2 {
		t.Fatalf("the big event came in %d batches of parts, want it in parts", pieces)
	}
	var e event.Event
	if json.Unmarshal(raw, &e) != nil || e.Error != fill {
		t.Fatalf("the big event on control: %d bytes of %d", len(e.Error), len(fill))
	}
}

// An event over a whole batch (3 MB, past MaxRecordBatch) goes in parts and
// reaches control whole and in its place, the events after it too. (Before:
// it was left out, with a log line only.)
func TestAnEventOverABatchGoesInParts(t *testing.T) {
	c := newPieceControl()
	_, at, fill := pieceWorld(t, c, 700<<10, true)
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "e1", "big", "e2")
	bigWhole(t, c, fill)
}

// An event a proxy's body limit refuses alone (1.2 MB under 512 KiB) goes in
// parts the proxy lets through, and the events queued behind it reach
// control after it. (Before: it stayed in the outbox, and every event behind
// it with it.)
func TestAnEventTooBigForTheProxyGoesInParts(t *testing.T) {
	c := newPieceControl()
	proxy := &bodyLimit{limit: 400 << 10, next: c}
	_, at, fill := pieceWorld(t, proxy, 700<<10, false)
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatalf("control did not take the record (the proxy refused %d)", proxy.refused.Load())
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "e1", "big", "e2")
	bigWhole(t, c, fill)
}

// A control that restarts while an event's parts go (its joins lost) asks
// for part 0 again; the event is stored once, whole, in its place.
func TestAnEventInPartsThroughARestartOfControl(t *testing.T) {
	c := newPieceControl()
	c.forget = func(n int) bool { return n == 2 }
	_, at, fill := pieceWorld(t, c, 700<<10, true)
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "e1", "big", "e2")
	bigWhole(t, c, fill)
}

// A runner that stops while an event's parts go leaves it to the next
// runner, which goes on from the part control says, and the event is stored
// once, whole, in its place.
func TestAnEventInPartsThroughARestartOfTheRunner(t *testing.T) {
	c := newPieceControl()
	c.hangUp = func(n int) bool { return n == 2 }
	r, at, fill := pieceWorld(t, c, 700<<10, true)
	if took, _ := at.forward(context.Background(), "s1", false); took {
		t.Fatal("control took the record through a call it never answered")
	}
	// The next runner of the machine: the same store, an attempt of its own.
	at2 := ownAttempt(r)
	at2.sent.after = at.sent.after
	if took, _ := at2.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the rest of the record")
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "e1", "big", "e2")
	bigWhole(t, c, fill)
}

// A turn whose events are all whole sends what it sent before: no event in
// parts, every event in one batch.
func TestWholeEventsGoAsBefore(t *testing.T) {
	c := newPieceControl()
	r, at := endWorld(t, c)
	for i := range 5 {
		recordOf(t, r, "e"+strconv.Itoa(i), strings.Repeat("x", 10<<10))
	}
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.bodies) != 1 || strings.Contains(string(c.bodies[0]), `"event_p`) {
		t.Fatalf("%d batches for a record of whole events, the first: %.200s", len(c.bodies), c.bodies[0])
	}
}

// An event bigger than an event may be (event.MaxEventBytes, lowered here
// to keep the test quick) is told in the record in its place: a record.left_out, under an id made from its own,
// that names its kind and size and holds nothing of its content.
func TestAnEventOverTheLargestIsToldInItsPlace(t *testing.T) {
	defer func(was int) { maxEventBytes = was }(maxEventBytes)
	maxEventBytes = 512 << 10
	c := newPieceControl()
	_, at, _ := pieceWorld(t, c, 700<<10, true)
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "e1", "big.left_out", "e2")
	c.mu.Lock()
	raw := c.data["big.left_out"]
	c.mu.Unlock()
	var e event.Event
	if json.Unmarshal(raw, &e) != nil || e.Kind != event.RecordLeftOut || e.LeftOut == nil || e.LeftOut.Event != "big" ||
		e.LeftOut.Kind != event.ModelResponded || e.LeftOut.Bytes <= int64(maxEventBytes) || e.Text != event.LeftOutText(e.LeftOut.Bytes) ||
		strings.Contains(string(raw), "a long tool output") || len(raw) > 4<<10 {
		t.Fatalf("the record.left_out: %.300s", raw)
	}
}

// A flush of the session's earlier turns that a proxy refuses for their size,
// even one part alone, while control answers the runner's other calls, fails
// the turn with its own reason, which names a proxy's body limit, never
// "check that the runner reaches control".
func TestAFlushAProxyRefusesForSizeSaysSo(t *testing.T) {
	c := newPieceControl()
	proxy := &bodyLimit{limit: 200, next: c}
	_, r, self := flushWorld(t, proxy)
	r.clock = beating(r)
	if r.flushSession(context.Background(), "s1", self) {
		t.Fatal("the flush said control took the session")
	}
	if !self.flushTooLarge {
		t.Fatal("the turn is not told that a proxy refused the session's turns for their size")
	}
	if strings.Contains(FlushTooLarge, "reaches control") || !strings.Contains(FlushTooLarge, "body limit") {
		t.Fatalf("FlushTooLarge: %q", FlushTooLarge)
	}
}

// A backlog of a call's bodies past 100 batches (120 pieces of 16 KiB, one
// a batch behind a proxy's 24 KiB limit) goes whole in one pass, while each batch moves
// something on control. (Fable 2026-12-23: a pass stopped after 100
// batches, and a flush read the rest as not taken.)
func TestABacklogOfManyBatchesGoesInOnePass(t *testing.T) {
	c := newPieceControl()
	r, at := endWorld(t, &bodyLimit{limit: 24 << 10, next: c}) // a batch holds one piece
	now := time.Now().UTC()
	var ps []body.Piece
	fill := strings.Repeat("x", 16<<10)
	for i := range 120 {
		ps = append(ps, body.Piece{Kind: body.Message, Label: "user", JSON: json.RawMessage(`{"n":` + strconv.Itoa(i) + `,"text":"` + fill + `"}`)})
	}
	if err := r.cfg.Store.KeepCall(body.Call{Exchange: "x1", Session: "s1", Vendor: "anthropic", Time: now, Size: 2,
		Request: body.Request{Top: json.RawMessage(`{"model":"m"}`), Pieces: ps}}); err != nil {
		t.Fatal(err)
	}
	if err := r.cfg.Store.KeepReply(body.Reply{Exchange: "x1", Status: 200, Stop: "end_turn", Time: now, Message: json.RawMessage(`{"reply":1}`)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.cfg.Store.Append(event.Event{ID: "req1", Kind: event.ModelRequested, Exchange: "x1", Time: now, Session: "s1", Turn: "t_1"}); err != nil {
		t.Fatal(err)
	}
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatalf("the backlog was not taken in one pass: %d bodies on control, %d calls still owed", c.bodyBatches, len(at.sent.owed))
	}
	if c.bodyBatches != 2 {
		t.Fatalf("control took %d bodies, want the call's request and reply", c.bodyBatches)
	}
}

// Control has no room for a big event at a turn's end (other turns' events
// hold it all): the same parts go again with the wait's own backoff for the
// attempt's lease, then the finish goes, and the record stays in the outbox.
// (Fable on f094287c: the finish never went, the heartbeats ended, and a
// turn that finished well ended as lost.)
func TestNoRoomAtATurnsEndLetsTheFinishGo(t *testing.T) {
	c := newPieceControl()
	c.noRoom = true
	r, at, _ := pieceWorld(t, c, 700<<10, true)
	r.lease, r.clock = 30*time.Second, noWait
	at.finish(context.Background(), queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
	c.mu.Lock()
	finishes, pieces := c.finishes, c.pieces
	c.mu.Unlock()
	if finishes != 1 {
		t.Fatalf("control took %d finishes, want 1", finishes)
	}
	if pieces != 1+triesInALease {
		t.Fatalf("the event's parts went %d times, want once and then a lease of tries (%d)", pieces, triesInALease)
	}
	if _, err := os.Stat(r.outboxPath("att_1")); err != nil {
		t.Fatalf("the record is not kept in the outbox: %v", err)
	}
}

// Control loses a big event after its last part, every time (it fails to
// store it and forgets it, or restarts): a restart from part 0 after a whole
// send counts as a failed try, and after recordTries the send ends as a
// batch control failed; the finish goes. (Fable on f094287c: the 5xx count
// started again on each 200 with next 0, and the event went again about
// 220 times.)
func TestAnEventControlLosesAtATurnsEndEndsAsFailed(t *testing.T) {
	c := newPieceControl()
	c.loseWhole = true
	r, at, _ := pieceWorld(t, c, 700<<10, true)
	r.lease, r.clock = 30*time.Second, noWait
	at.finish(context.Background(), queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
	c.mu.Lock()
	finishes, wholes := c.finishes, c.wholes
	c.mu.Unlock()
	if finishes != 1 {
		t.Fatalf("control took %d finishes, want 1", finishes)
	}
	if wholes != recordTries {
		t.Fatalf("the event went whole %d times, want %d", wholes, recordTries)
	}
}

// A flush of the session's earlier turns that control has no room for says
// so, never that the runner may not reach control.
func TestAFlushControlHasNoRoomForSaysSo(t *testing.T) {
	c := newPieceControl()
	c.noRoom = true
	w, r, self := flushWorld(t, c)
	if _, _, err := w.st.Append(event.Event{ID: "big", Kind: event.ToolCompleted, ToolID: "tu_1", Time: w.now, Session: "s1", Turn: "t_1",
		ToolOutput: strings.Repeat("a long output line\n", (2<<20)/19)}); err != nil {
		t.Fatal(err)
	}
	if r.flushSession(context.Background(), "s1", self) {
		t.Fatal("the flush said control took the session")
	}
	if !self.flushNoRoom || self.flushTooLarge {
		t.Fatalf("the turn is not told control had no room (no room %v, too large %v)", self.flushNoRoom, self.flushTooLarge)
	}
	if strings.Contains(FlushNoRoom, "reaches control") {
		t.Fatalf("FlushNoRoom: %q", FlushNoRoom)
	}
}

// An event over the learned batch size but no bigger than one part on the
// wire goes alone, as before: in parts it would take no fewer bytes.
func TestAnEventNoBiggerThanAPartGoesAlone(t *testing.T) {
	c := newPieceControl()
	r, at := endWorld(t, c)
	r.batch.Refused(256 << 10) // batches of at most 128 KiB
	recordOf(t, r, "mid", strings.Repeat("x", 200<<10))
	if took, _ := at.forward(context.Background(), "s1", false); !took {
		t.Fatal("control did not take the record")
	}
	c.mu.Lock()
	pieces := c.pieces
	c.mu.Unlock()
	if pieces != 0 {
		t.Fatalf("the event went in %d batches of parts, want alone", pieces)
	}
	wantOrder(t, c, "evt_r1", "evt_r2", "mid")
}
