package blobs

import "sync"

// Limit is the size of the bodies a runner sends control, learned from a
// proxy in front of control that refuses a body as too large (an unmarked
// 413, as nginx's client_max_body_size does): the one rule for a runner's
// record batches (runner.batchCap) and its packs (putPacks).
//
//   - A refusal halves it: the same items go again in bodies of at most half
//     the refused one, down to one item each (Refused).
//   - It grows back: after a run of sends in a row that went through at it,
//     each of at least half its size, it doubles, up to the caller's max
//     (Went); a smaller send says nothing of the limit, and neither counts
//     nor breaks the run. The run is limitGrowFrom
//     sends long, and twice as long each time a size it grew back to is
//     refused, up to limitGrowMax, so behind a real limit a refusal comes once
//     in a longer and longer run, never on every try.
//
// Its zero value is no size learned: the caller's max. It is kept in memory
// for the runner's life; a runner that starts learns it again.
type Limit struct {
	mu    sync.Mutex
	cur   int64 // the size learned; 0 when none is
	ok    int   // sends in a row that went through at cur
	after int   // how many make it grow: limitGrowFrom at first
	grown bool  // cur grew back since the last refusal
}

const (
	limitGrowFrom = 8
	limitGrowMax  = 1024
)

// Cap is the most bytes a body may hold now: the size learned, or max.
func (l *Limit) Cap(max int64) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cur == 0 || l.cur > max {
		return max
	}
	return l.cur
}

// Refused notes a body of size bytes a proxy refused as too large, and
// answers the size from now on and whether it is smaller than it was.
func (l *Limit) Refused(size int64) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	half := max(size/2, 1)
	if l.cur != 0 && l.cur <= half {
		return l.cur, false
	}
	if l.after == 0 {
		l.after = limitGrowFrom
	}
	if l.grown {
		// A size it grew back to is refused: the next run before it grows
		// again is twice as long.
		l.after, l.grown = min(2*l.after, limitGrowMax), false
	}
	l.cur, l.ok = half, 0
	return half, true
}

// Went notes a body of size bytes that went through. After a run of them
// at the size learned, each of at least half of it, the size doubles; at max
// or past it, none is learned any more.
func (l *Limit) Went(max, size int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cur == 0 || size < l.cur/2 {
		return
	}
	if l.after == 0 {
		l.after = limitGrowFrom
	}
	if l.ok++; l.ok < l.after {
		return
	}
	l.ok, l.grown = 0, true
	if l.cur *= 2; l.cur >= max {
		l.cur = 0
	}
}
