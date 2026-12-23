package jobs

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/store"
)

// The largest event the record takes is one that whole parts can join.
func TestMaxEventBytesIsWholeParts(t *testing.T) {
	if event.MaxEventBytes%PartSize != 0 || event.MaxEventBytes > MaxParts*PartSize {
		t.Fatalf("event.MaxEventBytes is %d: not whole parts of %d, or over a piece's %d", event.MaxEventBytes, PartSize, MaxParts*PartSize)
	}
}

// An event too big for a batch comes in parts (protocol 19), of any turn,
// not only one on its tool's own login: control joins them as a body's
// pieces, says the part it needs next while the event is not whole, and
// stores nothing of it until it is; once whole, it is stored once, by its
// own id, and its hash answered in held, also when every part is sent again
// (a runner that restarted, a reply that was lost).
func TestAnEventInPartsIsStoredOnceWhole(t *testing.T) {
	w := newOwnWorld(t, false)
	out := strings.Repeat("a tool's long output <&> ", (3<<20)/25)
	raw, _ := json.Marshal(event.Event{ID: "evt_big", Kind: event.ToolCompleted, Time: time.Now().UTC(), Session: w.job.Session,
		Turn: w.job.Turn, ToolID: "tu_1", ToolOutput: out})
	h, ps := partsOf(raw)
	stored := func() bool {
		_, found, err := w.st.EventByID(w.job.Session, w.job.Turn, "evt_big")
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	// sendParts sends ps in batches of at most four parts, as a runner's
	// batch holds (MaxBody), and answers the last batch's answer.
	sendParts := func(ps []RecordPart) (int, RecordAck) {
		var code int
		var ack RecordAck
		for i := 0; i < len(ps); i += 4 {
			if code, ack = w.record(t, RecordBatch{EventPiece: h, EventParts: ps[i:min(i+4, len(ps))]}); code != 200 {
				break
			}
		}
		return code, ack
	}
	half := 8
	if code, ack := sendParts(ps[:half]); code != 200 || ack.Next[h] != half || len(ack.Held) != 0 {
		t.Fatalf("the first parts: %d %+v", code, ack)
	}
	if stored() {
		t.Fatal("an event not whole is in the record")
	}
	// A runner that restarted sends from part 0: control says where it is.
	if code, ack := w.record(t, RecordBatch{EventPiece: h, EventParts: ps[:1]}); code != 200 || ack.Next[h] != half {
		t.Fatalf("part 0 again: %d %+v", code, ack)
	}
	if code, ack := sendParts(ps[half:]); code != 200 || ack.Stored != 1 || len(ack.Held) != 1 || ack.Held[0] != h {
		t.Fatalf("the last parts: %d %+v", code, ack)
	}
	e, found, err := w.st.EventByID(w.job.Session, w.job.Turn, "evt_big")
	if err != nil || !found || e.ToolOutput != out {
		t.Fatalf("the event on control: %v %v, %d bytes of output", found, err, len(e.ToolOutput))
	}
	// Every part again: held, and stored once.
	if code, ack := sendParts(ps); code != 200 || ack.Stored != 0 || len(ack.Held) != 1 {
		t.Fatalf("every part again: %d %+v", code, ack)
	}
	n := 0
	evs, err := w.st.After(0, store.Filter{Turn: w.job.Turn}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range evs {
		var x event.Event
		if json.Unmarshal(r.Data, &x) == nil && x.ID == "evt_big" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("the event is in the record %d times", n)
	}
}

// What a batch with an event in parts may not be: another event beside it,
// parts of another piece, or parts that do not join into what the hash names.
func TestAnEventPieceIsWellFormed(t *testing.T) {
	w := newOwnWorld(t, false)
	raw, _ := json.Marshal(event.Event{ID: "evt_x", Kind: event.ToolCompleted, Time: time.Now().UTC(), Session: w.job.Session,
		Turn: w.job.Turn, ToolID: "tu_1", ToolOutput: "x"})
	h, ps := partsOf(raw)
	_, ps2 := partsOf([]byte(`{"other":1}`))
	bad := ps[0]
	bad.Bytes = []byte(`{"not":"the event"}`)
	for name, b := range map[string]RecordBatch{
		"an event beside it":      {EventPiece: h, EventParts: ps, Events: []json.RawMessage{raw}},
		"parts of another piece":  {EventPiece: h, EventParts: ps2},
		"parts with no piece":     {EventParts: ps},
		"a piece that is no hash": {EventPiece: "x", EventParts: ps},
	} {
		if code, _ := w.record(t, b); code != 400 {
			t.Errorf("%s: %d, want 400", name, code)
		}
	}
	if code, _ := w.record(t, RecordBatch{EventPiece: h, EventParts: []RecordPart{bad}}); code != 400 {
		t.Errorf("parts not matching their hash: %d, want 400", code)
	}
}

// A record.left_out, sent in place of an event bigger than an event may be,
// is a kind a runner sends.
func TestARecordLeftOutIsTaken(t *testing.T) {
	w := newOwnWorld(t, false)
	raw, _ := json.Marshal(event.Event{ID: "evt_huge.left_out", Kind: event.RecordLeftOut, Time: time.Now().UTC(), Session: w.job.Session,
		Turn: w.job.Turn, Text: event.LeftOutText(70 << 20), LeftOut: &event.LeftOut{Event: "evt_huge", Kind: event.ToolCompleted, Bytes: 70 << 20}})
	if code, ack := w.record(t, RecordBatch{Events: []json.RawMessage{raw}}); code != 200 || ack.Stored != 1 {
		t.Fatalf("a record.left_out: %d %+v", code, ack)
	}
}
