package jobs

// An event too big for a record batch comes in parts (RecordBatch
// EventPiece, protocol 19), and control joins them here, apart from the
// pieces of a call's bodies (parts.go): each has room of its own, so an
// attempt's half-sent body never keeps its event out, nor the reverse.
//
// The room rule, which keeps control's memory bounded and lets no attempt,
// or a few, keep the others out for good:
//
//   - All event joins together hold at most EventsMaxBytes, and one attempt
//     joins one event at a time, of at most event.MaxEventBytes. A new
//     event of the attempt lets its earlier join go: a runner sends one at a
//     time, in order.
//   - A join holds its room only while it moves: one that gets no part for
//     eventIdle lets its room go, and so does a whole event the store could
//     not take yet (a failed write) once it is asked for no more.
//   - Room that frees goes to the attempt that asked first (first come,
//     first served, as Go's x/sync/semaphore.Weighted is, so a big event is
//     never passed over for ever by smaller ones that keep coming). An
//     attempt refused for room keeps its place while it asks again within
//     waitKeep; no later attempt starts a join before it.
//
// So an attempt that waits gets its room once the joins ahead of it end,
// each by its last part or by eventIdle with none, and the
// waiters ahead of it are served: a wait that has a bound, never one another
// attempt can make last.
//
// A stored event's join stays, with no room and no bytes, until eventIdle:
// the same parts again (the answer to its last batch lost on the way) are
// answered at once as held, never sent whole again.
//
// Memory: a join's bytes are reserved and allocated once, to the event's
// size in parts. Once whole, the event is decoded and its bytes let go; the
// decoded event stays until the store has it or refused it, so a store that
// failed takes it again with no part sent again. One whole event is decoded
// and stored at a time (store), so the copies a store makes are of one
// event, never of all the joins at once.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/staysup/agentbus/event"
)

const (
	// EventsMaxBytes bounds the bytes of events being joined, all attempts
	// together: four of the largest at once.
	EventsMaxBytes = 4 * event.MaxEventBytes
	// eventIdle is how long a join keeps its room with no part.
	eventIdle = time.Minute
	// waitKeep is how long an attempt refused for room keeps its place in
	// the line without asking again.
	waitKeep = 30 * time.Second
)

// errPieceNotJoined: an event's parts joined into bytes that are not JSON or
// do not hash to the piece's hash.
var errPieceNotJoined = errors.New("jobs: an event's parts did not join into JSON matching its hash")

type eventJoins struct {
	mu   sync.Mutex
	max  int // EventsMaxBytes when 0
	held int
	m    map[string]*eventJoin // by attempt
	line []waiter
	// store is held while one whole event is decoded and stored.
	store sync.Mutex
}

type eventJoin struct {
	hash              string
	count, next, room int
	buf               []byte
	ev                *event.Event // whole and decoded, until the store has it
	busy              bool         // a request decodes or stores it now
	stored            bool         // the store has it: its room and bytes are gone
	at                time.Time    // its last part, or its last use
	attempt           string
}

type waiter struct {
	attempt string
	at      time.Time
}

// joinStep is what a request's parts did: whole, the join to decode and
// store (decode, done); stored, the event stored already; else the part
// control needs next, and noRoom when the event could not start for want of
// room. While another request of the attempt decodes or stores its event (a
// runner's call ran out while the store was busy, and it sent the last parts
// again), next is the first of the parts sent: none is taken now, as when
// there is no room. It is no failure: a runner lets a turn's record go after
// a few of those.
type joinStep struct {
	whole  *eventJoin
	stored bool
	next   int
	noRoom bool
}

// add takes ps, parts of the event of attempt whose JSON hashes to hash.
func (j *eventJoins) add(attempt, hash string, ps []RecordPart, now time.Time) joinStep {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sweep(now)
	if j.m == nil {
		j.m = map[string]*eventJoin{}
	}
	cur := j.m[attempt]
	if cur != nil && cur.busy {
		return joinStep{next: firstOf(ps)}
	}
	if cur != nil && cur.hash != hash {
		j.release(cur)
		cur = nil
	}
	if cur != nil && cur.stored {
		cur.at = now
		return joinStep{stored: true}
	}
	if cur == nil {
		if len(ps) == 0 || ps[0].Index != 0 {
			return joinStep{next: 0}
		}
		room := ps[0].Count * PartSize
		if !j.admit(attempt, room, now) {
			return joinStep{next: 0, noRoom: true}
		}
		cur = &eventJoin{hash: hash, count: ps[0].Count, room: room, buf: make([]byte, 0, room), at: now, attempt: attempt}
		j.m[attempt] = cur
		j.held += room
	}
	if cur.ev == nil {
		for _, p := range ps {
			if p.Index != cur.next || p.Count != cur.count {
				continue
			}
			cur.buf = append(cur.buf, p.Bytes...)
			cur.next++
			cur.at = now
		}
		if cur.next < cur.count {
			return joinStep{next: cur.next}
		}
	}
	cur.busy, cur.at = true, now
	return joinStep{whole: cur}
}

func firstOf(ps []RecordPart) int {
	if len(ps) == 0 {
		return 0
	}
	return ps[0].Index
}

// decode answers the whole join's event, decoding its bytes the first time
// and letting them go. The caller holds store.
func (j *eventJoins) decode(cur *eventJoin) (event.Event, error) {
	if cur.ev != nil {
		return *cur.ev, nil
	}
	sum := sha256.Sum256(cur.buf)
	var ev event.Event
	if hex.EncodeToString(sum[:]) != cur.hash || json.Unmarshal(cur.buf, &ev) != nil {
		return event.Event{}, errPieceNotJoined
	}
	j.mu.Lock()
	cur.buf, cur.ev = nil, &ev
	j.mu.Unlock()
	return ev, nil
}

// done ends a request's use of the whole join by its reply's status: below
// 300, the store has the event, and its room and bytes go, the join kept as
// stored; any other below 500, the batch was refused, and the join goes;
// 500 or more (control failed), the decoded event stays for the next try,
// until it idles out.
func (j *eventJoins) done(cur *eventJoin, status int, now time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	cur.busy, cur.at = false, now
	switch {
	case status >= 200 && status < 300:
		j.held -= cur.room
		cur.room, cur.buf, cur.ev, cur.stored = 0, nil, nil, true
	case status > 0 && status < 500:
		j.release(cur)
	}
}

// admit says whether attempt may start a join of room bytes now, and keeps
// its place in the line when not.
func (j *eventJoins) admit(attempt string, room int, now time.Time) bool {
	max := j.max
	if max == 0 {
		max = EventsMaxBytes
	}
	at := -1
	for i, w := range j.line {
		if w.attempt == attempt {
			at = i
			break
		}
	}
	first := at == 0 || (at == -1 && len(j.line) == 0)
	if first && j.held+room <= max {
		if at == 0 {
			j.line = j.line[1:]
		}
		return true
	}
	if at == -1 {
		j.line = append(j.line, waiter{attempt, now})
	} else {
		j.line[at].at = now
	}
	return false
}

// sweep lets go of joins with no part for eventIdle, and of waiters that
// stopped asking.
func (j *eventJoins) sweep(now time.Time) {
	for _, cur := range j.m {
		if !cur.busy && now.Sub(cur.at) > eventIdle {
			j.release(cur)
		}
	}
	line := j.line[:0]
	for _, w := range j.line {
		if now.Sub(w.at) <= waitKeep {
			line = append(line, w)
		}
	}
	j.line = line
}

func (j *eventJoins) release(cur *eventJoin) {
	if j.m[cur.attempt] != cur {
		return
	}
	delete(j.m, cur.attempt)
	j.held -= cur.room
	cur.buf, cur.ev = nil, nil
}
