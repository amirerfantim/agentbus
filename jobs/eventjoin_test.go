package jobs

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/store"
	"github.com/staysup/agentbus/testwait"
)

// startParts are the first parts of an event of count parts, as add takes
// them: index 0, its hash h.
func startParts(h string, count int) []RecordPart {
	return []RecordPart{{Hash: h, Index: 0, Count: count, Bytes: make([]byte, PartSize)}}
}

// Room that frees goes to the attempt that asked first: one that comes
// later, and asks first once room frees, does not pass it.
func TestEventRoomFirstComeFirstServed(t *testing.T) {
	j := &eventJoins{max: 2 * 4 * PartSize}
	now := time.Unix(1000, 0)
	for _, a := range []string{"a", "b"} {
		if st := j.add(a, strings.Repeat("1", 64), startParts(strings.Repeat("1", 64), 4), now); st.noRoom {
			t.Fatalf("%s: %+v", a, st)
		}
	}
	if st := j.add("c", strings.Repeat("2", 64), startParts(strings.Repeat("2", 64), 4), now); !st.noRoom {
		t.Fatalf("c found room in a full pool: %+v", st)
	}
	if st := j.add("d", strings.Repeat("3", 64), startParts(strings.Repeat("3", 64), 1), now.Add(time.Second)); !st.noRoom {
		t.Fatalf("d found room in a full pool: %+v", st)
	}
	// a ends: room for c, and for d too, but c asked first.
	j.mu.Lock()
	j.release(j.m["a"])
	j.mu.Unlock()
	if st := j.add("d", strings.Repeat("3", 64), startParts(strings.Repeat("3", 64), 1), now.Add(2*time.Second)); !st.noRoom {
		t.Fatalf("d passed c, which asked first: %+v", st)
	}
	if st := j.add("c", strings.Repeat("2", 64), startParts(strings.Repeat("2", 64), 4), now.Add(2*time.Second)); st.noRoom {
		t.Fatalf("c, first in line, found no room: %+v", st)
	}
}

// A join that gets no part for eventIdle lets its room go, and a waiter
// that stops asking for waitKeep loses its place: neither keeps the others
// out for good.
func TestEventRoomIsNeverHeldForGood(t *testing.T) {
	j := &eventJoins{max: 4 * PartSize}
	now := time.Unix(1000, 0)
	h1, h2, h3 := strings.Repeat("1", 64), strings.Repeat("2", 64), strings.Repeat("3", 64)
	if st := j.add("a", h1, startParts(h1, 4), now); st.noRoom {
		t.Fatal("a found no room in an empty pool")
	}
	if st := j.add("b", h2, startParts(h2, 4), now); !st.noRoom {
		t.Fatal("b found room in a full pool")
	}
	// b stops asking; a stops sending.
	later := now.Add(eventIdle + time.Second)
	if st := j.add("c", h3, startParts(h3, 4), later); st.noRoom {
		t.Fatalf("c found no room after a went idle and b stopped asking: %+v", st)
	}
}

// storeFails is control's record whose writes fail while fail is above
// zero, as a full disk's would.
type storeFails struct {
	*store.Store
	fail atomic.Int32
}

func (f *storeFails) AppendOnceAll(evs []event.Event) ([]bool, error) {
	if f.fail.Add(-1) >= 0 {
		return nil, errors.New("disk full")
	}
	return f.Store.AppendOnceAll(evs)
}

// bigEventOf is a tool's output of about n bytes, as one event of w's turn,
// and its piece.
func bigEventOf(w *ownWorld, id string, n int) (string, []RecordPart, json.RawMessage) {
	raw, _ := json.Marshal(event.Event{ID: id, Kind: event.ToolCompleted, Time: time.Now().UTC(), Session: w.job.Session,
		Turn: w.job.Turn, ToolID: "tu_1", ToolOutput: strings.Repeat("a long output line\n", n/19)})
	h, ps := partsOf(raw)
	return h, ps, raw
}

// sendAll sends ps four a batch, as a runner's batch holds them, and answers
// the last batch's answer.
func (w *ownWorld) sendAll(t *testing.T, h string, ps []RecordPart) (int, RecordAck) {
	t.Helper()
	var code int
	var ack RecordAck
	for i := 0; i < len(ps); i += 4 {
		if code, ack = w.record(t, RecordBatch{EventPiece: h, EventParts: ps[i:min(i+4, len(ps))]}); code != 200 {
			break
		}
	}
	return code, ack
}

// An event whose store fails (a full disk) is kept decoded: the next try,
// with no part from 0, stores it, and so costs one batch, not the whole
// event again. (Fable on f094287c: the join went, the retry was answered 200
// with next 0, and an event of 64 MiB went again about 220 times.)
func TestAnEventControlCouldNotStoreIsStoredOnTheNextTry(t *testing.T) {
	var rec *storeFails
	w := newOwnWorldWith(t, false, func(st *store.Store) Recorder { rec = &storeFails{Store: st}; return rec })
	h, ps, _ := bigEventOf(w, "evt_big", 3<<20)
	rec.fail.Store(2)
	if code, _ := w.sendAll(t, h, ps); code != 500 {
		t.Fatalf("the event's last parts while the store fails: %d, want 500", code)
	}
	last := ps[len(ps)-1:]
	if code, _ := w.record(t, RecordBatch{EventPiece: h, EventParts: last}); code != 500 {
		t.Fatalf("the last part again while the store fails: %d, want 500 (the event kept, not asked for again)", code)
	}
	if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: last}); code != 200 || ack.Stored != 1 || len(ack.Held) != 1 {
		t.Fatalf("the last part again once the store takes it: %d %+v", code, ack)
	}
	if _, found, err := w.st.EventByID(w.job.Session, w.job.Turn, "evt_big"); err != nil || !found {
		t.Fatalf("the event on control: %v %v", found, err)
	}
}

// The answer to an event's last batch is lost on the way: the same batch
// again is answered as held, and the event is not asked for from part 0.
func TestALostAnswerToAnEventsLastPartIsHeld(t *testing.T) {
	w := newOwnWorld(t, false)
	h, ps, _ := bigEventOf(w, "evt_big", 3<<20)
	if code, ack := w.sendAll(t, h, ps); code != 200 || ack.Stored != 1 {
		t.Fatalf("the event: %d %+v", code, ack)
	}
	tail := ps[len(ps)-len(ps)%4:]
	if len(tail) == 0 {
		tail = ps[len(ps)-4:]
	}
	if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: tail}); code != 200 || len(ack.Held) != 1 || ack.Held[0] != h || ack.Stored != 0 {
		t.Fatalf("the last batch again: %d %+v, want held", code, ack)
	}
}

// An own-login turn's body piece half sent holds the attempt's room for
// bodies; its next event, too big for a batch, has room of its own and is
// stored. (Fable on f094287c: the event waited for the body's room, and the
// body was sent only after the event, for 2 hours.)
func TestAnEventBesideAHalfSentBodyOfItsAttempt(t *testing.T) {
	w := newOwnWorld(t, true)
	// The body: the first part of a piece of MaxParts parts, all the
	// attempt's room for bodies (PartsMaxPerAttempt).
	bh := strings.Repeat("b", 64)
	if code, ack := w.record(t, RecordBatch{Parts: []RecordPart{{Hash: bh, Index: 0, Count: MaxParts, Bytes: make([]byte, PartSize)}}}); code != 200 || ack.Next[bh] != 1 {
		t.Fatalf("the body's first part: %d %+v", code, ack)
	}
	h, ps, _ := bigEventOf(w, "evt_big", 2<<20)
	if code, ack := w.sendAll(t, h, ps); code != 200 || ack.Stored != 1 || len(ack.Held) != 1 {
		t.Fatalf("the event beside the half-sent body: %d %+v", code, ack)
	}
}

// A runner's call runs out while the store is busy, and it sends the last
// parts again: it hears that none is taken now, as when there is no room,
// never a 5xx, since a runner that hears a few of those lets the turn's
// record go. Once the store has the event, the same parts are held.
func TestAnEventStillBeingStoredIsNoFailure(t *testing.T) {
	var rec *storeWaits
	w := newOwnWorldWith(t, false, func(st *store.Store) Recorder {
		rec = &storeWaits{Store: st, in: make(chan struct{}), out: make(chan struct{})}
		return rec
	})
	h, ps, _ := bigEventOf(w, "evt_big", 3<<20)
	last := ps[len(ps)-1:]
	if code, ack := w.sendAll(t, h, ps[:len(ps)-1]); code != 200 || ack.Next[h] != len(ps)-1 {
		t.Fatalf("all but the last part: %d %+v", code, ack)
	}
	stored := make(chan int, 1)
	go func() {
		code, _ := w.record(t, RecordBatch{EventPiece: h, EventParts: last})
		stored <- code
	}()
	testwait.Recv2(t, "the store to be asked", rec.in)
	for range 4 {
		if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: last}); code != 200 || len(ack.Held) != 0 || ack.Next[h] != len(ps)-1 {
			t.Errorf("the last part again while the event is stored: %d %+v, want 200 and next %d", code, ack, len(ps)-1)
		}
	}
	close(rec.out)
	if code := testwait.Recv(t, "the event to be stored", stored); code != 200 {
		t.Fatalf("the event: %d", code)
	}
	if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: last}); code != 200 || len(ack.Held) != 1 {
		t.Fatalf("the last part again once stored: %d %+v, want held", code, ack)
	}
}

// storeWaits is control's record whose first write says it began (in) and
// waits (out).
type storeWaits struct {
	*store.Store
	once    sync.Once
	in, out chan struct{}
}

func (s *storeWaits) AppendOnceAll(evs []event.Event) ([]bool, error) {
	s.once.Do(func() { close(s.in); <-s.out })
	return s.Store.AppendOnceAll(evs)
}

// An event's parts that say it is over event.MaxEventBytes are refused at the
// first, before any room is taken for them.
func TestAnEventOverTheLimitIsRefusedAtItsFirstPart(t *testing.T) {
	w := newOwnWorld(t, false)
	h := strings.Repeat("c", 64)
	if code, _ := w.record(t, RecordBatch{EventPiece: h, EventParts: startParts(h, event.MaxEventBytes/PartSize+1)}); code != 400 {
		t.Fatalf("a part of an event over the limit: %d, want 400", code)
	}
	if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: startParts(h, event.MaxEventBytes/PartSize)}); code != 200 || ack.Next[h] != 1 {
		t.Fatalf("a part of an event at the limit: %d %+v", code, ack)
	}
}
