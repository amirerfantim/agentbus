package jobs

import (
	"encoding/json"
	"slices"
	"sync"
	"time"
)

// A piece being joined from a runner's parts (RecordPart), as OCI's chunked
// blob upload joins a blob: parts arrive in order, one out of order is left
// and the answer says the part needed next (RecordAck.Next), and the joined
// bytes are kept only when they hash to the piece's hash. The bytes joined so
// far are control's own work in progress, kept in memory until the piece is
// whole: a control that restarts answers part 0 next, and the runner sends
// the piece again from there.

// The bounds of the pieces being joined. A piece reserves room for all its
// parts when its first is taken, so one started always has room to finish;
// past PartsMaxBytes reserved, no new piece starts until one ends
// (CodeRabbit: four pieces short of their last part filled the room, and
// none could end). A piece not whole after PartsMaxAge is let go, as a
// runner gives up its outbox entry after OutboxMaxAge.
//
// One attempt reserves at most PartsMaxPerAttempt, so an attempt that
// stalls with pieces started leaves room for every other (CodeRabbit).
const (
	PartsMaxBytes      = 256 << 20
	PartsMaxPerAttempt = PartsMaxBytes / 4
	PartsMaxAge        = 2 * time.Hour
)

// partsNow is when a part arrives, for a join's age (PartsMaxAge): the one
// clock read of the joins, a body's pieces and an event's alike.
func partsNow() time.Time { return time.Now() }

type uploadKey struct{ attempt, hash string }

type upload struct {
	count int
	room  int // the bytes reserved: count parts of PartSize
	next  int
	buf   []byte
	at    time.Time
}

type partUploads struct {
	mu       sync.Mutex
	m        map[uploadKey]*upload
	reserved int
	byAtt    map[string]int // reserved, by attempt
	max      int            // PartsMaxBytes when 0
}

// joinParts takes ps, of the attempt's pieces, into ack: each piece held
// already or joined whole and kept goes in Held, one whose joined bytes are
// not JSON or not what its hash names goes in Refused, and one still being
// joined in Next, with the part it needs next.
func (s *Server) joinParts(attempt string, ps []RecordPart, ack *RecordAck) error {
	u := &s.parts
	now := partsNow()
	for _, p := range ps {
		k := uploadKey{attempt, p.Hash}
		u.mu.Lock()
		up := u.m[k]
		u.mu.Unlock()
		if up == nil {
			// A piece control holds already, of this turn or another: its
			// parts are not needed.
			if _, found, err := s.cfg.Record.PieceBytes(p.Hash); err != nil {
				return err
			} else if found {
				ack.held(p.Hash)
				continue
			}
		}
		whole, err := u.add(k, p, now)
		if err != nil {
			return err
		}
		if whole == nil {
			up := u.get(k)
			if up != nil {
				ack.next(p.Hash, up.next)
			} else {
				ack.next(p.Hash, 0)
			}
			continue
		}
		if !json.Valid(whole) {
			ack.refuse(p.Hash)
			continue
		}
		kept, err := s.cfg.Record.KeepPiece(p.Hash, whole)
		if err != nil {
			return err
		}
		if kept {
			ack.held(p.Hash)
		} else {
			ack.refuse(p.Hash)
		}
	}
	return nil
}

// add takes part p of the piece k, when it is the part the piece needs next
// and there is room, and answers the piece's bytes once it is whole.
func (u *partUploads) add(k uploadKey, p RecordPart, now time.Time) ([]byte, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.m == nil {
		u.m = map[uploadKey]*upload{}
	}
	for key, up := range u.m {
		if now.Sub(up.at) > PartsMaxAge {
			u.release(key, up)
		}
	}
	limit := u.max
	if limit == 0 {
		limit = PartsMaxBytes
	}
	up := u.m[k]
	if up == nil {
		// A new piece starts only with room for all of it.
		up = &upload{count: p.Count, room: p.Count * PartSize}
		if u.byAtt == nil {
			u.byAtt = map[string]int{}
		}
		if p.Index != 0 || u.reserved+up.room > limit || u.byAtt[k.attempt]+up.room > limit/4 {
			return nil, nil
		}
		u.reserved += up.room
		u.byAtt[k.attempt] += up.room
		u.m[k] = up
	}
	if p.Index != up.next || p.Count != up.count {
		// Out of order, or a different count: left, and the answer says
		// where the piece stands.
		return nil, nil
	}
	up.buf = append(up.buf, p.Bytes...)
	up.next++
	up.at = now
	if up.next < up.count {
		return nil, nil
	}
	u.release(k, up)
	return up.buf, nil
}

// release lets go of piece k and the room it reserved.
func (u *partUploads) release(k uploadKey, up *upload) {
	delete(u.m, k)
	u.reserved -= up.room
	if u.byAtt[k.attempt] -= up.room; u.byAtt[k.attempt] <= 0 {
		delete(u.byAtt, k.attempt)
	}
}

func (u *partUploads) get(k uploadKey) *upload {
	u.mu.Lock()
	defer u.mu.Unlock()
	if up := u.m[k]; up != nil {
		c := *up
		return &c
	}
	return nil
}

func (a *RecordAck) held(h string) {
	delete(a.Next, h)
	if !slices.Contains(a.Held, h) {
		a.Held = append(a.Held, h)
	}
}

func (a *RecordAck) refuse(h string) {
	delete(a.Next, h)
	if !slices.Contains(a.Refused, h) {
		a.Refused = append(a.Refused, h)
	}
}

func (a *RecordAck) next(h string, n int) {
	if a.Next == nil {
		a.Next = map[string]int{}
	}
	a.Next[h] = n
}
