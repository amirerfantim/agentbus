// Package store keeps every event in one SQLite file, in order.
//
// Each event gets a seq when it is written: 1, 2, 3 …, without gaps. Each store
// file has a random id, made once when the file is created. A cursor is the
// pair of the two, so a cockpit holding a seq from another file can tell.
//
// There is one writer. The store is an event.Sink, so the gateway writes into
// it through its own queue, and the client API writes through Append.
package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/staysup/agentbus/clock"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
	seq     INTEGER PRIMARY KEY,
	session TEXT    NOT NULL,
	turn    TEXT    NOT NULL,
	kind    TEXT    NOT NULL,
	time    INTEGER NOT NULL,
	client  TEXT    NOT NULL,
	data    TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS events_session ON events(session, seq);
CREATE INDEX IF NOT EXISTS events_kind ON events(kind, seq);
CREATE INDEX IF NOT EXISTS events_turn ON events(session, turn);
CREATE INDEX IF NOT EXISTS events_by_turn ON events(turn, seq);
CREATE INDEX IF NOT EXISTS events_time ON events(time);
-- A retry sends the same conversation, so the same turn: turn.started is kept
-- once per (session, turn).
CREATE UNIQUE INDEX IF NOT EXISTS events_turn_started ON events(session, turn)
	WHERE kind = 'turn.started' AND turn <> '';
-- POST /api/v0/turns finds the turn an idempotency key started (TurnByKey).
CREATE INDEX IF NOT EXISTS events_idempotency ON events(json_extract(data, '$.idempotency_key'))
	WHERE kind = 'turn.started';
-- Indexes on fields inside data. A filter on json_extract(data, ...) reads
-- each candidate row's whole JSON, and some events are large (a
-- changes.previewed can pass 500 KiB), so without these a lookup read every
-- event of its session, or of no session (2026-11-28: 74 ms per lookup at
-- 41,000 events, and a start of 20 s). A query matches an index only when it
-- spells the same expression, as the queries in this package do.
-- An event by its id, within its session and turn (AppendOnce, EventByID).
CREATE INDEX IF NOT EXISTS events_id ON events(session, turn, json_extract(data, '$.id'));
-- A workspace's events by the workspace they name (Applied, lastAction,
-- WorkspaceOutcome, LatestPreview).
CREATE INDEX IF NOT EXISTS events_workspace ON events(json_extract(data, '$.workspace'), kind);
-- A turn's workspace: the one its turn.started names, else its session
-- (resolvedWorkspace).
CREATE INDEX IF NOT EXISTS events_turn_workspace ON events((COALESCE(NULLIF(json_extract(data, '$.workspace'), ''), session)), session, turn)
	WHERE kind = 'turn.started';
-- A session's events of one kind, and a turn's: the turn list counts a turn's
-- calls and numbers its turns through them without reading an event's row.
-- Each ends in its equality columns, so the seq (the rowid) that follows
-- serves a seq bound too.
CREATE INDEX IF NOT EXISTS events_session_kind ON events(session, kind);
CREATE INDEX IF NOT EXISTS events_turn_kind ON events(session, turn, kind);
-- Every column the session list's activity reads (foldRange), so a fold from
-- the start reads this index, not every event's row.
CREATE INDEX IF NOT EXISTS events_activity ON events(session, kind, time, client);
-- Every field of a reply that the session list and the turn list add up, and
-- the exchange that pairs a reply with its call, so both read this index and
-- never a reply's row. A reply's row holds its whole text, and the rows lie
-- all over the file: reading them was most of a list's time (0.7.0: 9.6 s of
-- a 16.8 s first fold, at 50,000 replies). A query matches it only when it
-- spells the same expressions (usageSums, turnTotalsSQL, turnsSQL). kind
-- leads, though the index holds replies only: SQLite takes an index for
-- covering only when it holds every column a query names outside an
-- indexed expression, and these queries name kind.
CREATE INDEX IF NOT EXISTS events_replies ON events(kind, session, turn, COALESCE(json_extract(data, '$.exchange'), ''),
	json_type(data, '$.usage'),
	json_extract(data, '$.usage.input_tokens'), json_extract(data, '$.usage.output_tokens'),
	json_extract(data, '$.usage.cache_read_tokens'), json_extract(data, '$.usage.cache_write_tokens'),
	json_extract(data, '$.usage.cache_write_5m_tokens'), json_extract(data, '$.usage.cache_write_1h_tokens'),
	json_extract(data, '$.usage.cache_write_30m_tokens'), json_extract(data, '$.usage.cache_write_12h_tokens'),
	json_extract(data, '$.usage.output_incomplete'), json_extract(data, '$.cost_usd'), json_extract(data, '$.cost_complete'))
	WHERE kind = 'model.responded';
-- A model call is one turn's: its first event claims its exchange here, in
-- the same step as the event's write (appendIn), and an event of another
-- turn naming it is never stored (ErrCallOfAnotherTurn). A schema rule, so
-- two writers at once cannot both claim a call (Codex t_a95d6b80727ee643
-- P1: a check before the write let two turns' batches both pass).
CREATE TABLE IF NOT EXISTS call_turns (
	exchange TEXT PRIMARY KEY,
	session  TEXT NOT NULL,
	turn     TEXT NOT NULL
);
-- folder_grants was retired with the file routes (his call, 2026-11-25). A
-- record made before keeps its table; nothing reads or writes it.
-- The owner of this record: one row, made once. Every event names it (owner).
CREATE TABLE IF NOT EXISTS owner (
	id      TEXT PRIMARY KEY,
	created INTEGER NOT NULL
);
`

// Store is one events file. It is safe for concurrent use.
type Store struct {
	w     *sql.DB  // the one writer
	lock  *os.File // held with flock for the store's life
	r     *sql.DB  // readers
	id    string
	owner string // the record's one owner (Owner)
	path  string // the store's file, for its size (size.go)

	mu   sync.Mutex // serialises writes, guards last, subs and closed
	last int64
	// committed is the highest seq committed, which Last reads with no lock:
	// a list never waits for a write in progress (2026-12-08). last moves
	// inside a write's transaction; committed only once it is committed
	// (notify), so no reader is handed a seq whose events are not there.
	committed atomic.Int64
	subs      map[chan struct{}]struct{}
	closed    bool

	// folds are the session list's kept folds of the record (snapshotfold.go).
	folds folds
	// foldStarts, when set, is told of each fold before it reads the
	// record: a test's hook, to hold one fold while another list reads.
	foldStarts func(lo, hi int64)

	// sweepMu runs one piece sweep at a time, and sweepSeen, under mu, is
	// the running sweep's journal: the pieces a write named since it began
	// (prune.go, SweepPieces). Nil while no sweep runs.
	sweepMu   sync.Mutex
	sweepSeen map[string]bool
	// lacksQuery, when set, is told of each query Lacks runs and its
	// arguments: a test's hook, to count them and read their plans.
	lacksQuery func(query string, args []any)
	// sweepRead, when set, is told when a sweep has read what the calls
	// name, before it deletes anything: a test's hook, to keep a call then.
	sweepRead func()

	// idx is the search index's feeder, once started (searchindex.go).
	idx *indexer
	// idxStopped: Close has stopped the feeder; none starts after.
	idxStopped bool
	// pieceRead, when set, is told of each piece Search reads: a test's
	// hook, to see which pieces the search index let it skip.
	pieceRead func(hash string)
	// indexMatchRead, when set, is told of each match the search filter
	// reads from the index: a test's hook, to see the reads stay in the
	// session's span.
	indexMatchRead func()
	// freeDisk, when set, answers the free space beside the record in
	// place of the disk's own: a test's hook (size.go).
	freeDisk func(folder string) (int64, error)

	// OnError, if set, hears about an event Emit could not write. Emit has no
	// way to return the error. Set it before the first Emit.
	OnError func(error)

	// openSteps is how long each step of Open took (OpenSteps).
	openSteps []OpenStep
}

// OpenStep is one step of a store's open and how long it took: its name is
// one of a fixed list, never a path or a value from the record.
type OpenStep struct {
	Name string
	Took time.Duration
}

// OpenSteps is how long each step of the store's open took, in order, so a
// service can log where a slow start spent its time.
func (s *Store) OpenSteps() []OpenStep { return s.openSteps }

// ErrInUse means another process holds the store: two services writing one
// file would each number events on their own and lose some.
var ErrInUse = errors.New("store: another agentbus service is using this data folder")

// Open opens or creates the store at path. It takes an exclusive lock on
// path+".lock", next to the file, held until Close. A second Open of the same
// store, from this process or another, fails with ErrInUse.
func Open(path string) (*Store, error) {
	lock, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("store: open the lock file: %w", err)
	}
	// agentbus up looks at its built-in runner's lock for a moment (held,
	// cmd/agentbus/builtin.go), so a busy lock is tried for a second before
	// the store reads in use.
	for start := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			lock.Close()
			return nil, fmt.Errorf("store: lock: %w", err)
		}
		if time.Since(start) > time.Second {
			lock.Close()
			return nil, ErrInUse
		}
	}
	s, err := openLocked(path)
	if err != nil {
		unlockClose(lock)
		return nil, err
	}
	s.lock = lock
	// Absolute, so a later change of the working folder reads the same file.
	if abs, err := filepath.Abs(path); err == nil {
		s.path = abs
	} else {
		s.path = path
	}
	return s, nil
}

// OpenReadOnly opens the store at path for reading only, beside a service
// that may hold it: it takes no lock, makes no table and writes no id, and
// every write fails. For tools that read a record, such as
// tools/budgetcheck.
func OpenReadOnly(path string) (*Store, error) {
	q := url.Values{}
	q.Add("mode", "ro")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "query_only(1)")
	r, err := sql.Open("sqlite", fileURI(path, q))
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	if err := r.QueryRow(`SELECT value FROM meta WHERE key = 'store'`).Scan(new(string)); err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("store: open %s read-only: %w", path, err)
	}
	r.SetMaxOpenConns(4)
	return &Store{r: r, w: r, subs: map[chan struct{}]struct{}{}}, nil
}

func openLocked(path string) (*Store, error) {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	// Once a commit returns, the queue can save a reference to the event
	// or a runner can drop its own copy. Sync the WAL on every commit.
	q.Add("_pragma", "synchronous(FULL)")
	w, err := sql.Open("sqlite", fileURI(path, q))
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	w.SetMaxOpenConns(1)
	s := &Store{w: w, subs: map[chan struct{}]struct{}{}}
	if err := s.init(); err != nil {
		_ = w.Close()
		return nil, err
	}
	rq := url.Values{}
	rq.Add("_pragma", "busy_timeout(5000)")
	rq.Add("_pragma", "query_only(1)")
	r, err := sql.Open("sqlite", fileURI(path, rq))
	if err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("store: open: %w", err)
	}
	r.SetMaxOpenConns(4)
	s.r = r
	return s, nil
}

// fileURI names the file as a SQLite file: URI with its path escaped. A bare
// path would not do: SQLite and the driver read everything after a ? as
// parameters, so /data?one/events.db would open /data.
func fileURI(path string, q url.Values) string {
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: q.Encode()}
	return u.String()
}

func (s *Store) init() error {
	last := clock.Now()
	step := func(name string) {
		now := clock.Now()
		// A wall clock set back during the open reads as no time, not a
		// negative span in the log.
		s.openSteps = append(s.openSteps, OpenStep{name, max(0, now.Sub(last))})
		last = now
	}
	tx, err := s.w.Begin()
	if err != nil {
		return fmt.Errorf("store: init: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(schema); err != nil {
		return fmt.Errorf("store: create tables: %w", err)
	}
	if _, err := tx.Exec(callsSchema); err != nil {
		return fmt.Errorf("store: create tables: %w", err)
	}
	if err := addTopPiecesColumn(tx); err != nil {
		return fmt.Errorf("store: add calls.top_pieces: %w", err)
	}
	if _, err := tx.Exec(consumerSchema); err != nil {
		return fmt.Errorf("store: create tables: %w", err)
	}
	if _, err := tx.Exec(planSchema); err != nil {
		return fmt.Errorf("store: create tables: %w", err)
	}
	step("schema")
	// 0.6.5 renamed the run's two child events: session.opened became
	// run.started and session.closed became run.ended, so their names no
	// longer read as the session closing. A store from before keeps the old
	// names, which no reader folds any more, so rename them once on open, in
	// both the kind column (the folds read it) and the stored JSON's kind (the
	// events API serves it). Runs a second time over nothing; no other field
	// moves.
	if _, err := tx.Exec(
		`UPDATE events SET kind = 'run.started', data = json_set(data, '$.kind', 'run.started') WHERE kind = 'session.opened';
		UPDATE events SET kind = 'run.ended', data = json_set(data, '$.kind', 'run.ended') WHERE kind = 'session.closed';`); err != nil {
		return fmt.Errorf("store: rename run events: %w", err)
	}
	step("rename_runs")
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("store: make id: %w", err)
	}
	// Made once: a second Open finds the row and keeps it.
	if _, err := tx.Exec(`INSERT INTO meta(key, value) VALUES('store', ?) ON CONFLICT DO NOTHING`,
		"st_"+hex.EncodeToString(b)); err != nil {
		return fmt.Errorf("store: write id: %w", err)
	}
	if err := tx.QueryRow(`SELECT value FROM meta WHERE key = 'store'`).Scan(&s.id); err != nil {
		return fmt.Errorf("store: read id: %w", err)
	}
	// The owner, made once, like the store's id: the one row a second Open
	// finds and keeps.
	o := make([]byte, 8)
	if _, err := rand.Read(o); err != nil {
		return fmt.Errorf("store: make owner: %w", err)
	}
	if _, err := tx.Exec(`INSERT INTO owner(id, created) SELECT ?, ? WHERE NOT EXISTS (SELECT 1 FROM owner)`,
		"own_"+hex.EncodeToString(o), time.Now().UnixNano()); err != nil {
		return fmt.Errorf("store: write owner: %w", err)
	}
	if err := tx.QueryRow(`SELECT id FROM owner ORDER BY created LIMIT 1`).Scan(&s.owner); err != nil {
		return fmt.Errorf("store: read owner: %w", err)
	}
	step("ids")
	// A record from before call_turns: each call is claimed by the turn of
	// its first event, once. The mark is read first: in the statement, the
	// check came after each call's row was read, so every start read every
	// call (0.7.0: 142 ms at 50,000 calls).
	var claimed int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM meta WHERE key = 'call_turns'`).Scan(&claimed); err != nil {
		return fmt.Errorf("store: claim calls: %w", err)
	}
	if claimed == 0 {
		if _, err := tx.Exec(claimCallsSQL); err != nil {
			return fmt.Errorf("store: claim calls: %w", err)
		}
	}
	step("claim_calls")
	// A record from before plan_latest: each group's latest plan reading,
	// once.
	if _, err := tx.Exec(planFill); err != nil {
		return fmt.Errorf("store: keep plan readings: %w", err)
	}
	step("plan_readings")
	// The next seq follows the highest the record holds, or the floor a
	// rewrite kept when it left out the newest events (store/compact.go,
	// seqFloorKey), so a seq is never handed out twice.
	if err := tx.QueryRow(`SELECT MAX(COALESCE((SELECT MAX(seq) FROM events), 0),
		COALESCE((SELECT CAST(value AS INTEGER) FROM meta WHERE key = '` + seqFloorKey + `'), 0))`).Scan(&s.last); err != nil {
		return fmt.Errorf("store: read last seq: %w", err)
	}
	step("last_seq")
	if err := tx.Commit(); err != nil {
		return err
	}
	step("commit")
	s.committed.Store(s.last)
	return nil
}

// claimCallsSQL claims each call of a record from before call_turns for
// the turn of its first event, and marks it done.
const claimCallsSQL = `INSERT INTO call_turns(exchange, session, turn)
		SELECT json_extract(data, '$.exchange'), session, turn FROM events
		WHERE kind IN ('model.requested', 'model.responded') AND COALESCE(json_extract(data, '$.exchange'), '') <> ''
		ORDER BY seq
		ON CONFLICT(exchange) DO NOTHING;
		INSERT INTO meta(key, value) VALUES('call_turns', '1') ON CONFLICT DO NOTHING;`

// ID is the store's random id, made when the file was created.
func (s *Store) ID() string { return s.id }

// Owner is the id of the record's one owner, made when the file was
// created: whose authority every event here happened under. Every grant the
// API resolves names it, and every event stored carries it (appendLocked).
func (s *Store) Owner() string { return s.owner }

// Last is the highest seq committed so far; 0 for an empty store. It takes
// no lock, so it never waits for a write (TestLastDoesNotWaitForAWrite).
func (s *Store) Last() int64 {
	return s.committed.Load()
}

// ErrClosed is returned by Append after Close.
var ErrClosed = errors.New("store: closed")

// Append writes e and returns it with its Seq. stored is false, with no error,
// for a turn.started whose (session, turn) is already stored: that request was
// a retry.
func (s *Store) Append(e event.Event) (out event.Event, stored bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLocked(e)
}

// runEndedOfHoldSQL counts a hold's run.ended: a search of
// events_session_kind under the write lock, not a read of every event of the
// session (2 ms at 41,000 events, 2026-11-28).
const runEndedOfHoldSQL = `SELECT COUNT(*) FROM events WHERE session = ? AND kind = 'run.ended'
	AND json_extract(data, '$.hold') = ?`

// countByIDSQL counts the events of a session and turn with an id: one
// read of events_id, which AppendOnce makes under the write lock.
const countByIDSQL = `SELECT COUNT(*) FROM events WHERE session = ? AND turn = ? AND json_extract(data, '$.id') = ?`

// AppendOnce is Append of an event another service already stored under
// its own seq, such as a runner's turn sent to the control plane: one whose
// id this store holds for the same session and turn is not stored again, so
// a batch sent twice is stored once. e must have an ID.
func (s *Store) AppendOnce(e event.Event) (stored bool, err error) {
	if e.ID == "" {
		return false, errors.New("store: an event sent on needs its id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	if err := s.w.QueryRow(countByIDSQL, e.Session, e.Turn, e.ID).Scan(&n); err != nil {
		return false, fmt.Errorf("store: read %s: %w", e.Kind, err)
	}
	if n > 0 {
		return false, nil
	}
	_, stored, err = s.appendLocked(e)
	return stored, err
}

// AppendFirst is Append of an event a turn holds once, such as tools.listed:
// when the store already holds an event of e's kind for e's session and turn,
// nothing is stored and stored is false. The check and the write are one step
// under the store's lock, so two at once store one. e must name a turn.
func (s *Store) AppendFirst(e event.Event) (stored bool, err error) {
	if e.Turn == "" {
		return false, errors.New("store: an event a turn holds once needs its turn")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	if err := s.w.QueryRow(`SELECT COUNT(*) FROM events WHERE session = ? AND turn = ? AND kind = ?`,
		e.Session, e.Turn, string(e.Kind)).Scan(&n); err != nil {
		return false, fmt.Errorf("store: read %s: %w", e.Kind, err)
	}
	if n > 0 {
		return false, nil
	}
	_, stored, err = s.appendLocked(e)
	return stored, err
}

// AppendForKey appends e unless an event of e's kind already carries e's
// idempotency_key; then nothing is written. idPath names where the created
// noun's id sits in the event data ($.workspace or $.session), so a retry gets
// the id and request_hash the key first made, and the caller can refuse a
// reused key that carries other fields. The check and the write are one step
// under the store's lock, so two concurrent retries with the same key write one
// event. With an empty key it is a plain append (stored true).
func (s *Store) AppendForKey(e event.Event, idPath string) (existingID, existingHash string, stored bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", "", false, ErrClosed
	}
	if e.IdempotencyKey != "" {
		var id, hash sql.NullString
		err = s.w.QueryRow(`SELECT json_extract(data, '`+idPath+`'), json_extract(data, '$.request_hash')
			FROM events WHERE kind = ? AND json_extract(data, '$.idempotency_key') = ? ORDER BY seq LIMIT 1`,
			string(e.Kind), e.IdempotencyKey).Scan(&id, &hash)
		if err == nil {
			return id.String, hash.String, false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", "", false, fmt.Errorf("store: append for key: %w", err)
		}
	}
	_, stored, err = s.appendLocked(e)
	return "", "", stored, err
}

// appendLocked is Append with s.mu held.
func (s *Store) appendLocked(e event.Event) (out event.Event, stored bool, err error) {
	if s.closed {
		return e, false, ErrClosed
	}
	if !claims(e) {
		out, stored, err = s.appendIn(s.w, e)
	} else {
		// A call's claim and its event are one transaction.
		tx, terr := s.w.Begin()
		if terr != nil {
			return e, false, fmt.Errorf("store: write %s: %w", e.Kind, terr)
		}
		last := s.last
		out, stored, err = s.appendIn(tx, e)
		if err == nil {
			err = tx.Commit()
		}
		if err != nil {
			_ = tx.Rollback()
			s.last = last
			return e, false, err
		}
	}
	if err == nil && stored {
		s.notify()
	}
	return out, stored, err
}

// AppendOnceAll is AppendOnce of each of evs, in one transaction: each
// stored unless an event of its id is, and none at all when one names a call
// another turn claimed (ErrCallOfAnotherTurn). A runner's batch goes so.
func (s *Store) AppendOnceAll(evs []event.Event) (stored []bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	tx, err := s.w.Begin()
	if err != nil {
		return nil, fmt.Errorf("store: write events: %w", err)
	}
	last := s.last
	fail := func(err error) ([]bool, error) {
		_ = tx.Rollback()
		s.last = last
		return nil, err
	}
	stored = make([]bool, len(evs))
	for i, e := range evs {
		if e.ID == "" {
			return fail(errors.New("store: an event sent on needs its id"))
		}
		var n int
		if err := tx.QueryRow(countByIDSQL, e.Session, e.Turn, e.ID).Scan(&n); err != nil {
			return fail(fmt.Errorf("store: read %s: %w", e.Kind, err))
		}
		if n > 0 {
			continue
		}
		if _, stored[i], err = s.appendIn(tx, e); err != nil {
			return fail(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fail(fmt.Errorf("store: write events: %w", err))
	}
	if slices.Contains(stored, true) {
		s.notify()
	}
	return stored, nil
}

// ErrCallOfAnotherTurn: an event names a model call another turn's events
// name. It is not stored.
var ErrCallOfAnotherTurn = errors.New("store: the event names a model call of another turn")

// ErrNeverStored: this event can never be stored, whatever the store's own
// state: it cannot be written as JSON, or what the record holds of its turn's
// origin cannot be read. Any other error of a write is the store's.
var ErrNeverStored = errors.New("store: the event can never be stored")

// claims says e claims its model call for its turn (call_turns).
func claims(e event.Event) bool {
	return e.Exchange != "" && (e.Kind == event.ModelRequested || e.Kind == event.ModelResponded)
}

// execer is the writer or one of its transactions.
type execer interface {
	Exec(query string, args ...any) (sql.Result, error)
	QueryRow(query string, args ...any) *sql.Row
}

// appendIn writes e through x, under the store's lock, and moves s.last.
func (s *Store) appendIn(x execer, e event.Event) (out event.Event, stored bool, err error) {
	if s.closed {
		return e, false, ErrClosed
	}
	if claims(e) {
		if _, err := x.Exec(`INSERT INTO call_turns(exchange, session, turn) VALUES(?, ?, ?) ON CONFLICT(exchange) DO NOTHING`,
			e.Exchange, e.Session, e.Turn); err != nil {
			return e, false, fmt.Errorf("store: claim a call: %w", err)
		}
		var session, turn string
		if err := x.QueryRow(`SELECT session, turn FROM call_turns WHERE exchange = ?`, e.Exchange).Scan(&session, &turn); err != nil {
			return e, false, fmt.Errorf("store: claim a call: %w", err)
		}
		if session != e.Session || turn != e.Turn {
			return e, false, ErrCallOfAnotherTurn
		}
	}
	// One run.ended per hold: a hold is a run, and it ends once. Whoever
	// writes it first (the engine, a runner's forwarded record, control's
	// sweep for a turn whose job ended without it) closes the hold; a later
	// one is not stored, so a turn never has two competing ends. The check
	// and the write are one step under the store's lock.
	if e.Kind == event.RunEnded && e.Hold != "" {
		var n int
		if err := x.QueryRow(runEndedOfHoldSQL, e.Session, e.Hold).Scan(&n); err != nil {
			return e, false, fmt.Errorf("store: read %s: %w", e.Kind, err)
		}
		if n > 0 {
			e.Seq = 0
			return e, false, nil
		}
	}
	e.Seq = s.last + 1
	// The record names its owner on every event, beside the actor. An event
	// sent on from another store (a runner's) gets this record's owner: the
	// owner is control's fact, never a sender's claim.
	e.Owner = s.owner
	if err := s.identify(x, &e); err != nil {
		return e, false, fmt.Errorf("store: identify %s: %w", e.Kind, err)
	}
	// Every event reaches the record through here, so no credential does
	// (event.Event.Clean). The event handed back is the one stored.
	e, data, err := e.CleanJSON()
	if err != nil {
		return e, false, fmt.Errorf("%w: encode %s: %w", ErrNeverStored, e.Kind, err)
	}
	res, err := x.Exec(`INSERT INTO events(seq, session, turn, kind, time, client, data)
		VALUES(?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(session, turn) WHERE kind = 'turn.started' AND turn <> '' DO NOTHING`,
		e.Seq, e.Session, e.Turn, string(e.Kind), e.Time.UnixNano(), e.Client, string(data))
	if err != nil {
		return e, false, fmt.Errorf("store: write %s: %w", e.Kind, err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return e, false, fmt.Errorf("store: write %s: %w", e.Kind, err)
	} else if n == 0 {
		e.Seq = 0
		return e, false, nil
	}
	s.last = e.Seq
	return e, true, nil
}

// notify signals each reader after a write.
func (s *Store) notify() {
	s.committed.Store(s.last)
	for ch := range s.subs {
		select {
		case ch <- struct{}{}:
		default: // already signalled
		}
	}
}

// Emit implements event.Sink.
func (s *Store) Emit(e event.Event) {
	if _, _, err := s.Append(e); err != nil && s.OnError != nil {
		s.OnError(err)
	}
}

// Notify returns a channel that receives a signal after each write. A signal
// can stand for several writes, so the reader then reads everything after its
// own cursor. Call cancel when done.
func (s *Store) Notify() (ch <-chan struct{}, cancel func()) {
	c := make(chan struct{}, 1)
	s.mu.Lock()
	s.subs[c] = struct{}{}
	s.mu.Unlock()
	return c, func() {
		s.mu.Lock()
		delete(s.subs, c)
		s.mu.Unlock()
	}
}

// Close stops writes and closes the file.
func (s *Store) Close() error {
	s.stopIndex() // it takes the lock for each batch
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	// The lock goes last, once the file is closed.
	if s.lock == nil { // OpenReadOnly: one handle, no lock
		return s.r.Close()
	}
	err := errors.Join(s.r.Close(), s.w.Close())
	unlockClose(s.lock)
	return err
}

// unlockClose releases the flock held on f, then closes f. Closing alone is
// not enough: the lock belongs to the open file, and a child forked by
// another goroutine holds a copy of every file until it execs, so the lock
// would stay held until then and the next Open would read the store in use
// (2026-12-15, a service stopped and started again in one process). LOCK_UN
// releases it for every copy.
func unlockClose(f *os.File) {
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

// Record is one stored event: its seq, kind and JSON, which includes the seq.
type Record struct {
	Seq  int64
	Kind event.Kind
	Data json.RawMessage
}

// Filter picks events.
type Filter struct {
	// Session, when Only is set, keeps that session's events plus every
	// events.dropped that lists the session or says all_sessions.
	Session string
	Only    bool
	// Turn, when set, keeps that turn's events only, and no events.dropped:
	// a drop names sessions, never turns. Nor a session.status_changed: it
	// is control's record of the session, tied to the turn only to say which
	// request it is of, so a runner that shares control's store never sends
	// it on as its turn's (jobs.RunnerKinds refuses it). It takes the place of Session and
	// Only, except that TurnSession, when set, keeps only that session's
	// events of the turn: the same turn id can be in two sessions.
	Turn        string
	TurnSession string
	// Run, with Turn and TurnSession, keeps also that session's events of
	// no turn that name Turn as their run (event.Event Run): a probe the
	// run's agent made. A runner sends a run's calls by it.
	Run bool
	// Kinds, with Session and Only and no Turn, keeps only that session's
	// events of these kinds, and no events.dropped.
	Kinds []string
}

// PageBytes bounds the event JSON one page holds in memory: 1,000 events of
// 128 KiB would otherwise hold over 130 MB. A page always holds at least one
// event, so a single event over the budget still pages forward.
const PageBytes = 8 << 20

// After returns up to limit events with seq greater than after, oldest first,
// within PageBytes.
func (s *Store) After(after int64, f Filter, limit int) ([]Record, error) {
	recs, _, err := s.Page(after, f, limit, PageBytes)
	return recs, err
}

// ApprovalEvents returns every approval.requested and approval.decided event in
// the store, oldest first, decoded. Control derives the pending approvals from
// them (a requested with no decided for the same approval id), from whichever
// runner's gateway refused the command. Approvals are low-volume, like
// plan.usage, so a scan by kind is enough.
func (s *Store) ApprovalEvents() ([]event.Event, error) {
	rows, err := s.r.Query(`SELECT data FROM events WHERE kind IN (?, ?) ORDER BY seq`,
		string(event.ApprovalRequested), string(event.ApprovalDecided))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []event.Event
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		var e event.Event
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Page returns events with seq greater than after, oldest first: at most
// limit of them, and no more event JSON than maxBytes unless the first event
// alone is larger. more says whether further events match, so the next page
// starts after the last seq returned.
func (s *Store) Page(after int64, f Filter, limit, maxBytes int) (recs []Record, more bool, err error) {
	var rows *sql.Rows
	if f.Turn != "" && f.TurnSession != "" && f.Run {
		// Two lookups, each on events_turn(session, turn): the turn's own
		// events, and the session's events of no turn, whose run is read
		// only there. Neither reads the rest of the session.
		rows, err = s.r.Query(`SELECT seq, kind, data FROM (
				SELECT seq, kind, data FROM events WHERE session = ? AND turn = ? AND seq > ? AND kind <> 'session.status_changed'
				UNION ALL
				SELECT seq, kind, data FROM events WHERE session = ? AND turn = '' AND seq > ? AND json_extract(data, '$.run') = ?
			) ORDER BY seq LIMIT ?`,
			f.TurnSession, f.Turn, after, f.TurnSession, after, f.Turn, limit+1)
	} else if f.Turn != "" && f.TurnSession != "" {
		rows, err = s.r.Query(`SELECT seq, kind, data FROM events WHERE turn = ? AND session = ? AND seq > ? AND kind <> 'session.status_changed' ORDER BY seq LIMIT ?`,
			f.Turn, f.TurnSession, after, limit+1)
	} else if f.Turn != "" {
		rows, err = s.r.Query(`SELECT seq, kind, data FROM events WHERE turn = ? AND seq > ? AND kind <> 'session.status_changed' ORDER BY seq LIMIT ?`,
			f.Turn, after, limit+1)
	} else if f.Only && len(f.Kinds) > 0 {
		args := []any{f.Session}
		for _, k := range f.Kinds {
			args = append(args, k)
		}
		args = append(args, after, limit+1)
		rows, err = s.r.Query(`SELECT seq, kind, data FROM events WHERE session = ? AND kind IN (?`+strings.Repeat(",?", len(f.Kinds)-1)+
			`) AND seq > ? ORDER BY seq LIMIT ?`, args...)
	} else if f.Only {
		rows, err = s.r.Query(`SELECT seq, kind, data FROM events
			WHERE seq > ? AND (
				(session = ? AND kind <> 'events.dropped')
				OR (kind = 'events.dropped' AND (
					json_extract(data, '$.all_sessions') = 1
					OR EXISTS (SELECT 1 FROM json_each(data, '$.sessions') WHERE value = ?))))
			ORDER BY seq LIMIT ?`, after, f.Session, f.Session, limit+1)
	} else {
		rows, err = s.r.Query(`SELECT seq, kind, data FROM events WHERE seq > ? ORDER BY seq LIMIT ?`, after, limit+1)
	}
	if err != nil {
		return nil, false, fmt.Errorf("store: read events: %w", err)
	}
	defer rows.Close()
	size := 0
	for rows.Next() {
		if len(recs) == limit {
			return recs, true, nil
		}
		var r Record
		var data string
		if err := rows.Scan(&r.Seq, &r.Kind, &data); err != nil {
			return nil, false, fmt.Errorf("store: read events: %w", err)
		}
		if len(recs) > 0 && size+len(data) > maxBytes {
			return recs, true, nil
		}
		size += len(data)
		r.Data = json.RawMessage(data)
		recs = append(recs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: read events: %w", err)
	}
	return recs, false, nil
}

// Continuation is what a session's next turn needs: the harness and folder of
// its latest turn or run that names them (agentFrom), the resume_id from its
// latest run.ended that carries one, and whether a run's child for it is
// still running.
type Continuation struct {
	Known bool // the store has events of the session (session.created included)
	// Ran is true when the session has a prior run of a model (a turn.started
	// or run.started, withModel), so a next turn continues it. A session with
	// only a session.created, or only turns that ran no model, has not run:
	// its next turn is its first. It tells a continuation from a first turn
	// without reading the agent, which a gateway session leaves empty.
	Ran     bool
	Harness string // the harness, such as claude
	Folder  string
	// FolderRef: the reference of the person's folder, from the same
	// event; "" for a session from before references.
	FolderRef string
	ResumeID  string
	Open      bool
	// AgentID, Access and KeyEnv come from the same event as Harness: the
	// saved agent, how it reaches its model, and the name of its key's
	// variable. Empty for a session started by harness name alone.
	AgentID        ids.AgentID
	Access, KeyEnv string
	// Model is the model the same event's run was started with: "" for the
	// harness's default. A next turn that names no agent and no model keeps
	// it.
	Model string
	// ResumeStale: a turn that got the earlier turns as text (continuity
	// transcript) started after the run.ended that gave ResumeID, or the
	// run that gave it ran another harness than Harness. That id names a
	// conversation from before the switch, without the turns since, and
	// maybe another vendor's. The second test holds when the switch's turn
	// had nothing to show as text, so it says no continuity (run.asText).
	ResumeStale bool
	// ResumeOwnLogin: the run that gave ResumeID ran on its tool's own login
	// (its run.started's own_login), so the resume is in the real home of
	// the runner's user, not in a clean home of the session's.
	ResumeOwnLogin bool
	// ResumeSessionHome: the run that gave ResumeID ran with HOME at the
	// session's own home in a wall (its run.started's session_home), so the
	// resume is there, whatever its login.
	ResumeSessionHome bool
	// ResumeAgentHome: the run that gave ResumeID ran in this saved agent's
	// own home (its run.started's agent_home), so the resume is there. Empty
	// when it ran in the person's config.
	ResumeAgentHome ids.AgentID
	// RanSinceResume: a turn that ran no model (continuity none) started
	// after the run.ended that gave ResumeID. The vendor's conversation
	// does not hold it, so a turn that would resume gets the earlier turns
	// as text instead, where it is shown.
	RanSinceResume bool
	// CopyReplaced: a turn of the session, one that ran only a command
	// included, ran in a copy of its workspace that was removed since
	// (workspace.closed), and no turn that reached its model (reachedModel)
	// has started after that, so no agent of the session was told. False for
	// a session with no turn before the removal: it has no earlier work to be
	// wrong about. Only control's record holds workspace.closed; a runner's
	// never does.
	CopyReplaced bool
	// CopyReset: by the same rule, the copy the next turn runs in was reset by
	// a discard (workspace.discarded). With CopyReplaced, the new copy was
	// reset too; a discard before the close is not told, since the copy it
	// reset is gone.
	CopyReset bool
}

// reachedModel is, in SQL, that the turn of turn.started t ran a model that
// read what the turn was given: the vendor accepted (2xx) a call of the
// agent's own line, which carries the turn's notes. For a turn whose calls no
// gateway saw, that its agent exited with no error. A turn that never got
// that far told its agent nothing, so what it was to be told waits for the
// next one.
const reachedModel = `COALESCE(json_extract(t.data, '$.continuity'), '') <> 'none'
	AND (EXISTS(SELECT 1 FROM events r WHERE r.session = t.session AND r.turn = t.turn AND r.kind = 'model.responded'
			AND json_extract(r.data, '$.status') BETWEEN 200 AND 299 AND COALESCE(json_extract(r.data, '$.side'), 0) = 0)
		OR (NOT EXISTS(SELECT 1 FROM events q WHERE q.session = t.session AND q.turn = t.turn AND q.kind = 'model.requested')
			AND EXISTS(SELECT 1 FROM events d WHERE d.session = t.session AND d.turn = t.turn AND d.kind = 'run.ended'
				AND json_extract(d.data, '$.exit_code') = 0)))`

// copyEndsSQL reads, for session ?1, the latest close and the latest discard of
// its workspace after its first turn, 0 for none. Each ended what the turns
// before it did in the copy and nobody applied: a close removed the copy, a
// discard reset it. A session's workspace never changes, so the first turn
// names it. Both wait in the workspace's lane for the turns before them, and
// their event is stored before a later turn can start, so the record's order
// is the order they ran in. A discard's dropped_turns are not read: they leave
// out a turn an update folded into its merge, whose work goes too.
const copyEndsSQL = `SELECT COALESCE(MAX(CASE c.kind WHEN 'workspace.closed' THEN c.seq END), 0),
		COALESCE(MAX(CASE c.kind WHEN 'workspace.discarded' THEN c.seq END), 0)
	FROM events c, (SELECT t.seq AS seq, COALESCE(NULLIF(json_extract(t.data, '$.workspace'), ''), t.session) AS ws
		FROM events t WHERE t.session = ?1 AND t.kind = 'turn.started' ORDER BY t.seq LIMIT 1) first
	WHERE json_extract(c.data, '$.workspace') = first.ws AND c.kind IN ('workspace.closed', 'workspace.discarded') AND c.seq > first.seq`

// lastToldSQL is the start of session ?1's latest turn that reached its model,
// 0 for none: the latest turn that was told what there was to tell.
const lastToldSQL = `SELECT COALESCE((SELECT t.seq FROM events t WHERE t.session = ?1 AND t.kind = 'turn.started' AND ` + reachedModel + `
	ORDER BY t.seq DESC LIMIT 1), 0)`

// copyEnds reads copyEndsSQL.
func (s *Store) copyEnds(session string) (closed, discarded int64, err error) {
	if err = s.r.QueryRow(copyEndsSQL, session).Scan(&closed, &discarded); err != nil {
		err = fmt.Errorf("store: read session: %w", err)
	}
	return closed, discarded, err
}

// withModel passes over the events of a turn that ran no model (continuity
// none, run.ByNone), such as a shell turn. Continuation uses it, so a turn
// continues from the session's model turns.
// The session's agent is no longer read from turns: it is its session.agent
// (SessionHarness, the snapshot's agent). Such a turn is still part of
// the session's history: SessionTurns and Transcript list it, and own
// replay shows what it ran (RanText). The folder (sessionFolder) needs none:
// a turn's folder is its session's.
const withModel = `COALESCE(json_extract(data, '$.continuity'), '') <> 'none'`

// Continuation reads what the session's next turn needs, as of now.
func (s *Store) Continuation(id string) (Continuation, error) {
	var c Continuation
	var agent, folder, folderRef, resume, agentID, access, keyEnv, model sql.NullString
	var resumeAgentHome string
	err := s.r.QueryRow(`WITH latest AS (SELECT data FROM events
				WHERE session = ?1 AND `+agentFrom+` AND `+withModel+` ORDER BY seq DESC LIMIT 1)
		SELECT
			EXISTS(SELECT 1 FROM events WHERE session = ?1),
			EXISTS(SELECT 1 FROM events WHERE session = ?1 AND kind IN ('turn.started', 'run.started') AND `+withModel+`),
			(SELECT json_extract(data, '$.agent') FROM latest),
			(SELECT json_extract(data, '$.folder') FROM latest),
			(SELECT json_extract(data, '$.folder_ref') FROM latest),
			(SELECT json_extract(data, '$.agent_id') FROM latest),
			(SELECT json_extract(data, '$.access') FROM latest),
			(SELECT json_extract(data, '$.key_env') FROM latest),
			(SELECT json_extract(data, '$.model') FROM latest),
			(SELECT json_extract(data, '$.resume_id') FROM events
				WHERE session = ?1 AND kind = 'run.ended' AND json_extract(data, '$.resume_id') IS NOT NULL
				ORDER BY seq DESC LIMIT 1),
			EXISTS(SELECT 1 FROM events t WHERE t.session = ?1 AND t.kind = 'turn.started'
				AND json_extract(t.data, '$.continuity') = 'transcript'
				AND t.seq > (SELECT seq FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1))
			OR COALESCE(COALESCE((SELECT json_extract(r.data, '$.agent') FROM events r WHERE r.session = ?1 AND r.kind = 'run.started'
				AND json_extract(r.data, '$.hold') = (SELECT json_extract(data, '$.hold') FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)
				ORDER BY r.seq LIMIT 1), (SELECT json_extract(data, '$.agent') FROM latest)) <> (SELECT json_extract(data, '$.agent') FROM latest), 0),
			EXISTS(SELECT 1 FROM events t WHERE t.session = ?1 AND t.kind = 'turn.started'
				AND json_extract(t.data, '$.continuity') = 'none'
				AND t.seq > (SELECT seq FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1))
			OR EXISTS(SELECT 1 FROM events t WHERE t.session = ?1 AND t.kind = 'files.removed'
				AND (json_extract(t.data, '$.removed.home') = 1 OR json_extract(t.data, '$.removed.home_gone') = 1)
				AND COALESCE((SELECT json_extract(r.data, '$.session_home') FROM events r WHERE r.session = ?1 AND r.kind = 'run.started'
					AND json_extract(r.data, '$.hold') = (SELECT json_extract(data, '$.hold') FROM events WHERE session = ?1 AND kind = 'run.ended'
						AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)
					ORDER BY r.seq LIMIT 1), 0)
				AND t.seq > (SELECT seq FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)),
			COALESCE((SELECT json_extract(r.data, '$.own_login') FROM events r WHERE r.session = ?1 AND r.kind = 'run.started'
				AND json_extract(r.data, '$.hold') = (SELECT json_extract(data, '$.hold') FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)
				ORDER BY r.seq LIMIT 1), 0),
			COALESCE((SELECT json_extract(r.data, '$.session_home') FROM events r WHERE r.session = ?1 AND r.kind = 'run.started'
				AND json_extract(r.data, '$.hold') = (SELECT json_extract(data, '$.hold') FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)
				ORDER BY r.seq LIMIT 1), 0),
			COALESCE((SELECT json_extract(r.data, '$.agent_home') FROM events r WHERE r.session = ?1 AND r.kind = 'run.started'
				AND json_extract(r.data, '$.hold') = (SELECT json_extract(data, '$.hold') FROM events WHERE session = ?1 AND kind = 'run.ended'
					AND json_extract(data, '$.resume_id') IS NOT NULL ORDER BY seq DESC LIMIT 1)
				ORDER BY r.seq LIMIT 1), '')`,
		id).Scan(&c.Known, &c.Ran, &agent, &folder, &folderRef, &agentID, &access, &keyEnv, &model, &resume, &c.ResumeStale, &c.RanSinceResume, &c.ResumeOwnLogin, &c.ResumeSessionHome, &resumeAgentHome)
	if err != nil {
		return c, fmt.Errorf("store: read session: %w", err)
	}
	c.Harness, c.Folder, c.FolderRef, c.ResumeID = agent.String, folder.String, folderRef.String, resume.String
	c.AgentID, c.Access, c.KeyEnv, c.Model = ids.AgentID(agentID.String), access.String, keyEnv.String, model.String
	c.ResumeAgentHome = ids.AgentID(resumeAgentHome)
	closed, discarded, err := s.copyEnds(id)
	if err != nil {
		return c, err
	}
	if closed > 0 || discarded > 0 {
		var told int64
		if err := s.r.QueryRow(lastToldSQL, id).Scan(&told); err != nil {
			return c, fmt.Errorf("store: read session: %w", err)
		}
		c.CopyReplaced, c.CopyReset = closed > told, discarded > max(told, closed)
	}
	holds, err := s.OpenHolds(s.Last())
	if err != nil {
		return c, err
	}
	for _, h := range holds {
		if h.Session == id {
			c.Open = true
		}
	}
	return c, nil
}

// madeHere is a session.created that names a workspace: AgentBus made the
// session (POST /api/v0/sessions), so it builds every turn's context from its
// own record and the session takes its next turn whatever its turns ran. A
// session first seen from a terminal has none. The session list's resumable
// and the queue (Made, for every turn job's queue.Spec.Made, which the
// runner's engine reads) both read this one test. Only control's record holds
// session.created; a runner's never does.
const madeHere = `kind = 'session.created' AND COALESCE(json_extract(data, '$.workspace'), '') <> ''`

// Made says AgentBus made the session (madeHere). Read it on control only.
func (s *Store) Made(session string) (bool, error) {
	var made bool
	if err := s.r.QueryRow(`SELECT EXISTS(SELECT 1 FROM events WHERE session = ?1 AND `+madeHere+`)`, session).Scan(&made); err != nil {
		return false, fmt.Errorf("store: session made: %w", err)
	}
	return made, nil
}

// SessionHarness returns the harness of the session's own agent
// (session.agent), such as claude, or shell for a command session: the
// session row's agent (ownHarness). It is "" for a session with no agent.
// Control shows it as the agent that asked for an approval, in place of the
// shell tool the command came from.
func (s *Store) SessionHarness(session string) (string, error) {
	var id, h string
	err := s.r.QueryRow(`SELECT COALESCE(json_extract(data, '$.agent_id'), ''), COALESCE(json_extract(data, '$.agent'), '')
		FROM events WHERE session = ? AND kind = 'session.agent' ORDER BY seq LIMIT 1`, session).Scan(&id, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("store: session harness: %w", err)
	}
	if got := ownHarness(id, h, nil); got != "" || id == "" {
		return got, nil
	}
	// A saved agent of a session.agent from 0.6.14: the harness its latest
	// turn in the session ran on.
	var last sql.NullString
	err = s.r.QueryRow(`SELECT json_extract(data, '$.agent') FROM events WHERE session = ? AND kind = 'turn.started'
		AND json_extract(data, '$.agent_id') = ? ORDER BY seq DESC LIMIT 1`, session, id).Scan(&last)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("store: session harness: %w", err)
	}
	return last.String, nil
}

// KeyedTurn is the turn an idempotency key started.
type KeyedTurn struct {
	Session, Turn string
	RequestHash   string
}

// TurnByKey finds the turn.started stored with idempotency_key key: the first
// one, which is the only one, since POST /api/v0/turns checks the key before it
// stores a turn.
func (s *Store) TurnByKey(key string) (t KeyedTurn, found bool, err error) {
	var hash sql.NullString
	err = s.r.QueryRow(`SELECT session, turn, json_extract(data, '$.request_hash') FROM events
		WHERE kind = 'turn.started' AND json_extract(data, '$.idempotency_key') = ?
		ORDER BY seq LIMIT 1`, key).Scan(&t.Session, &t.Turn, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return t, false, nil
	}
	if err != nil {
		return t, false, fmt.Errorf("store: read turn by key: %w", err)
	}
	t.RequestHash = hash.String
	return t, true, nil
}

// TurnEnded reports whether the record holds a turn.ended for turn: control's
// record that the turn's job ended, whatever its outcome. A reactor reads this
// to learn a turn ended, in place of the scheduler's job table (C0).
func (s *Store) TurnEnded(turn string) (bool, error) {
	if turn == "" {
		return false, nil
	}
	var n int
	err := s.r.QueryRow(`SELECT EXISTS(SELECT 1 FROM events WHERE turn = ? AND kind = ?)`,
		turn, string(event.TurnEnded)).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("store: read turn ended: %w", err)
	}
	return n > 0, nil
}

// Ended reports whether the record holds the end of subject: a turn's
// turn.ended, or a command's command.ended (both keyed on turn). It is what a
// delivery on reads to learn its subject ended (queue.FireOns).
func (s *Store) Ended(subject string) (bool, error) {
	if subject == "" {
		return false, nil
	}
	var n int
	err := s.r.QueryRow(`SELECT EXISTS(SELECT 1 FROM events WHERE turn = ? AND kind IN (?, ?))`,
		subject, string(event.TurnEnded), string(event.CommandEnded)).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("store: read ended: %w", err)
	}
	return n > 0, nil
}

// Known reports whether the store has any event of the session: a session
// seen only through the gateway counts.
func (s *Store) Known(id string) (bool, error) {
	var n int
	err := s.r.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM events WHERE session = ? LIMIT 1)`, id).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("store: read session: %w", err)
	}
	return n > 0, nil
}

// RunOf is the agent and folder of the session's latest run.started that
// names them: the run or next turn that started its latest child. Empty for a
// session no run started.
func (s *Store) RunOf(session string) (agent, folder string, err error) {
	var a, f sql.NullString
	err = s.r.QueryRow(`SELECT json_extract(data, '$.agent'), json_extract(data, '$.folder') FROM events
		WHERE session = ? AND kind = 'run.started' AND COALESCE(json_extract(data, '$.agent'), '') <> ''
		ORDER BY seq DESC LIMIT 1`, session).Scan(&a, &f)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("store: read session: %w", err)
	}
	return a.String, f.String, nil
}

// agentFrom picks the events that name a session's agent and folder: a
// turn.started a run's turn stamped, a run's run.started, and an older
// store's session.registered. The latest one wins: they agree within one run,
// and a later run's own values are the current ones.
const agentFrom = `kind IN ('turn.started', 'run.started', 'session.registered')
	AND COALESCE(json_extract(data, '$.agent'), '') <> ''`

// OpenHold is a hold that has a run.started and no run.ended: a run's
// child still running, or one the previous service left behind.
type OpenHold struct {
	Session string
	Hold    string
	Turn    string // the turn its run.started named; empty in an older store
}

// OpenHolds lists the holds opened and not closed, up to seq hi.
func (s *Store) OpenHolds(hi int64) ([]OpenHold, error) {
	rows, err := s.r.Query(`SELECT session, json_extract(data, '$.hold') AS hold, MAX(turn) FROM events
		WHERE seq <= ? AND kind IN ('run.started', 'run.ended')
		GROUP BY session, hold
		HAVING SUM(kind = 'run.started') > 0 AND SUM(kind = 'run.ended') = 0
		ORDER BY MIN(seq)`, hi)
	if err != nil {
		return nil, fmt.Errorf("store: read holds: %w", err)
	}
	defer rows.Close()
	var out []OpenHold
	for rows.Next() {
		var h OpenHold
		var hold sql.NullString
		if err := rows.Scan(&h.Session, &hold, &h.Turn); err != nil {
			return nil, fmt.Errorf("store: read holds: %w", err)
		}
		h.Hold = hold.String
		out = append(out, h)
	}
	return out, rows.Err()
}

// OpenHoldsOfTurn lists the holds of turn opened and not closed: each run of
// the turn whose run.started the record holds without its run.ended.
func (s *Store) OpenHoldsOfTurn(turn string) ([]OpenHold, error) {
	rows, err := s.r.Query(`SELECT session, json_extract(data, '$.hold') AS hold FROM events
		WHERE turn = ? AND kind IN ('run.started', 'run.ended')
		GROUP BY session, hold
		HAVING SUM(kind = 'run.started') > 0 AND SUM(kind = 'run.ended') = 0
		ORDER BY MIN(seq)`, turn)
	if err != nil {
		return nil, fmt.Errorf("store: read holds: %w", err)
	}
	defer rows.Close()
	var out []OpenHold
	for rows.Next() {
		h := OpenHold{Turn: turn}
		var hold sql.NullString
		if err := rows.Scan(&h.Session, &hold); err != nil {
			return nil, fmt.Errorf("store: read holds: %w", err)
		}
		h.Hold = hold.String
		out = append(out, h)
	}
	return out, rows.Err()
}

// runsStartedSQL lists the turns of the run.started events stored after one
// seq and up to another: a search of events_kind, only the runs started
// between the two (TestRunsStartedBetweenUsesItsIndex).
const runsStartedSQL = `SELECT DISTINCT turn FROM events INDEXED BY events_kind
	WHERE kind = 'run.started' AND seq > ? AND seq <= ? AND turn <> ''`

// RunsStartedBetween lists the turns that had a run.started stored after seq
// lo and up to seq hi.
func (s *Store) RunsStartedBetween(lo, hi int64) ([]string, error) {
	rows, err := s.r.Query(runsStartedSQL, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("store: read runs: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var turn string
		if err := rows.Scan(&turn); err != nil {
			return nil, fmt.Errorf("store: read runs: %w", err)
		}
		out = append(out, turn)
	}
	return out, rows.Err()
}

// CloseStaleHolds stores run.ended for every hold still open. The service
// calls it when it starts: those children were the previous process's, which
// can no longer report their exit. Each is unsettled: the previous process
// stopped without confirming that the turn's calls were stored (its event
// queue may have held some), so own replay never builds a history from what
// is left of such a turn.
func (s *Store) CloseStaleHolds(now time.Time, newID func() string) (int, error) {
	holds, err := s.OpenHolds(s.Last())
	if err != nil {
		return 0, err
	}
	for _, h := range holds {
		if _, _, err := s.Append(event.Event{ID: newID(), Kind: event.RunEnded, Time: now,
			Session: h.Session, Turn: h.Turn, Hold: h.Hold, Unsettled: true, State: RunFailed}); err != nil {
			return 0, err
		}
	}
	return len(holds), nil
}

// CopyTo writes a copy of the whole record to a new file at path, consistent
// as of one moment, while the store stays open. agentbus up gives its built-in
// runner, a process of its own since 0.6.7, its first record this way.
func (s *Store) CopyTo(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.w.Exec(`VACUUM INTO ?`, path); err != nil {
		return fmt.Errorf("store: copy: %w", err)
	}
	return nil
}
