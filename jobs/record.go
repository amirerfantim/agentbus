package jobs

// A runner's record of a turn, sent to the control plane while the turn
// runs and once more at its end, so the control plane's record holds the
// turn as a turn on its own machine does: what a cockpit reads (GET
// /api/v0/sessions, /turns, /calls), while the turn runs. Each event keeps
// its id, so a batch sent twice is stored once. No runner path reaches
// the control plane: an event's folder (the copy's, on the runner) is
// dropped; its folder_ref stays. A turn's start and its run's name the folder
// control's own record holds for the job's workspace instead: the person's
// folder on agentbus up, whose built-in runner is a process of its own, and
// none on a server, which knows another machine's folder by reference only.

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/staysup/agentbus/applied"
	"github.com/staysup/agentbus/body"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// RecordBatch is the body of POST /api/v0/runner/attempts/{id}/record: events of
// the attempt's turn, as the runner's own record stored them.
type RecordBatch struct {
	Number int               `json:"number" doc:"The attempt's number."`
	Events []json.RawMessage `json:"events" doc:"The turn's events, at most 500, each with its id and the job's turn id as turn."`
	// Parts and Bodies are the kept bodies of the turn's model calls, of a
	// turn on its tool's own login only: its runner's gateway sent them to
	// the vendor and kept them, and control's relay never saw them
	// (protocol 10). They go with the events, through the one outbox path.
	// Every body travels one way, whatever its size: as pieces, each in
	// parts of PartSize bytes tagged with the whole piece's hash, which
	// control joins in order and holds only when they match that hash. A
	// call's request and a reply are pieces too (CallManifest,
	// ReplyManifest), naming their other pieces by hash; a Body names one by
	// its hash alone, so no entry of a batch grows with a body (Codex
	// t_a95d6b80727ee643 P2: a call of 20,000 messages listed its pieces in
	// one entry past a batch). It is the chunked upload of OCI's
	// distribution spec: chunks in order, the next one the server needs said
	// back, the digest checked on the whole, and a manifest naming blobs by
	// digest last.
	Parts  []RecordPart `json:"parts,omitempty" doc:"Of a turn on its tool's own login: parts of the pieces of its model calls' bodies. Parts and bodies together at most 500."`
	Bodies []RecordBody `json:"bodies,omitempty" doc:"Of a turn on its tool's own login: its model calls' kept requests and replies, each by the hash of its manifest piece."`
	// EventPiece and EventParts carry one event too big for a batch, of any
	// turn (protocol 19): its JSON is a piece, sent in parts as a body's
	// pieces are, and the batch that names it holds no other event. Control
	// joins the parts (parts.go) and, once the piece is whole and matches
	// its hash, takes it as the batch's one event, by the same rules as any
	// other, and answers the hash in Held. A piece not whole yet is no
	// event: control answers the part it needs next, and holds the joined
	// bytes in memory only, never on disk.
	EventPiece string       `json:"event_piece,omitempty" doc:"The SHA-256 of one event's JSON that is too big for a batch, in hex. The batch holds no other event, and its event_parts are of this piece."`
	EventParts []RecordPart `json:"event_parts,omitempty" doc:"Parts of event_piece, in order from the part control needs next. Control takes the event once its parts are whole, and answers its hash in held; the same parts after it took the event are answered held too. While control has no room for the event (other attempts' large events hold it), next names part 0 and no part is taken: send them again later. While it still stores the event for an earlier request, next names the first part sent: the same. A 5xx after the last part keeps the event on control, and the same parts again store it."`
}

// PartSize is the size of every part of a piece but its last. Its base64
// fits a batch with room to spare, so a part always goes.
const PartSize = 256 << 10

// MaxParts bounds a piece's parts: 64 MiB, the most a runner's gateway keeps
// of bodies waiting at once (gateway/bodies.go), so no kept piece is bigger.
const MaxParts = 256

// RecordPart is part Index of Count of the piece whose bytes hash to Hash.
// Bytes go base64, never as raw JSON: encoding/json would escape <, > and &
// in a raw message, which changes the bytes and can grow them six times
// (Codex t_640640cb3ee6ed63 P2). Every part but the last is PartSize bytes.
type RecordPart struct {
	Hash  string `json:"hash" doc:"The SHA-256 of the whole piece's bytes, in hex."`
	Index int    `json:"index" doc:"The part's place, from 0. Control takes parts in order: one it does not need yet is left, and its answer says the part it needs next."`
	Count int    `json:"count" doc:"How many parts the piece has, 1 to 256."`
	Bytes []byte `json:"bytes" doc:"The part's bytes, in base64. Every part but the last holds 262144 bytes."`
}

// Body kinds.
const (
	BodyCall  = "call"
	BodyReply = "reply"
)

// RecordBody is a model call's kept request or reply, by the hash of the
// piece that is its manifest: a CallManifest or a ReplyManifest, as JSON.
type RecordBody struct {
	Exchange string `json:"exchange" doc:"The call: an exchange of one of the turn's events."`
	Kind     string `json:"kind" enum:"call,reply" doc:"call: the request; reply: the reply."`
	Hash     string `json:"hash" doc:"The SHA-256 of its manifest piece."`
}

// CallManifest is a model call's kept request (store.CallContext), as the
// runner's store holds it, every credential the runner handled hidden: its
// top-level fields and its pieces, each a piece named by hash.
//
// A runner of protocol 13 names the whole top as one piece (Top). One of 14
// sends it split (body.SplitTop) as TopParts: the skeleton's text between
// placeholders, and the top's large values as pieces named by hash between
// them. Control joins them, so it holds no piece of the whole top as well as
// the call's row, and a large value it already holds is not sent again. The
// manifest piece, one per call, still holds the skeleton's text and a hash
// per large value.
type CallManifest struct {
	Vendor   string        `json:"vendor"`
	Time     time.Time     `json:"time"`
	Size     int           `json:"size"`
	Top      string        `json:"top,omitempty"`
	TopParts []TopPart     `json:"top_parts,omitempty"`
	Pieces   []RecordPiece `json:"pieces"`
}

// TopPart is one part of a CallManifest's top: text of its skeleton, or a
// piece named by hash. Exactly one is set. Text is a JSON string, so control
// hides its own credentials in it when it keeps the manifest
// (store.KeepPiece), as it does in every other piece; base64 would hide
// them from that (Fable t_22f2d2290ae8dee0 P2). A string carries only valid
// UTF-8 byte for byte, so a runner sends a top whose text is not valid UTF-8
// whole, in Top.
type TopPart struct {
	Text string `json:"text,omitempty"`
	Hash string `json:"hash,omitempty"`
}

// RecordPiece is one piece of a CallManifest, by its hash.
type RecordPiece struct {
	Kind  string `json:"kind"`
	Label string `json:"label,omitempty"`
	Hash  string `json:"hash"`
}

// ReplyManifest is a model call's kept reply (store.Reply), its rebuilt
// message a piece named by hash.
type ReplyManifest struct {
	Status  int       `json:"status"`
	Stop    string    `json:"stop,omitempty"`
	Time    time.Time `json:"time"`
	Message string    `json:"message"`
}

// RunnerKinds are the event kinds a runner may send in a RecordBatch: those
// its run engine (run/), its gateway and adapters, and its replay write for
// a turn. Every other kind is control's own and is refused: events.dropped
// (the store's, marking other sessions'), turn.changed and turn.applied
// (control's record of a job's end, outcome.go), plan.usage (control's
// reading of a subscription it holds, gateway/plan.go; taken from a runner
// only for a turn on its tool's own login, own.go), tools.listed
// (control's tool server), session.renamed (the API), control's operations
// in no session, the retired kinds, and a program's x.* kinds.
var RunnerKinds = map[event.Kind]bool{
	event.TurnStarted: true, event.ModelRequested: true, event.ModelResponded: true,
	event.ToolRequested: true, event.ToolCompleted: true, event.TurnCompleted: true,
	event.RunStarted: true, event.RunEnded: true, event.ContextAdded: true,
	event.NetworkRefused: true, event.SchemaUnexpected: true, event.ReplayFailed: true,
	event.HistoryShortened: true, event.HistoryCompacted: true, event.NoteHeld: true,
	// The run engine records a turn's start without part of its session's
	// history beside its turn.started, in the batch that starts the turn
	// (run/run.go): a kind left off here refused the turn's start.
	event.HistoryMissing: true,
	event.ToolRefused:    true, event.CallRefused: true, event.VendorCalled: true,
	// A runner's gateway raises approval.requested when it holds an Ask, and
	// records approval.decided itself when the hold times out or the agent
	// disconnects (gateway/hold.go); both must reach control's record, so the
	// approval lists and then stops listing. A person's answer is control's own
	// approval.decided (api/approvals.go), written directly.
	event.ApprovalRequested: true, event.ApprovalDecided: true,
	// A runner reads the writes a turn's wall refused once its command ends
	// and records each before run.ended (run/run.go); a kind left off here
	// refused the whole batch, run.ended with it (found in review
	// 2026-12-07, t_be441d7bc08a9c3d).
	event.WallRefused: true,
	// A runner tells an event too big for the record in its place
	// (protocol 19).
	event.RecordLeftOut: true,
}

// RecordAck answers a RecordBatch: how many events were new, and where each
// piece its parts named stands.
type RecordAck struct {
	Stored int `json:"stored"`
	// Held are the pieces control holds now, joined or held before: a call
	// naming them can go.
	Held []string `json:"held,omitempty" doc:"Pieces control holds, of those the batch's parts named."`
	// Next is, for each piece control is still joining, the part it needs
	// next: the runner goes on from there, after a part out of order too.
	Next map[string]int `json:"next,omitempty" doc:"For each piece still being joined, the index of the part control needs next."`
	// Refused are pieces whose joined parts are not JSON or do not hash to
	// their hash: control never holds them, and the runner gives up the
	// bodies that name them.
	Refused []string `json:"refused,omitempty" doc:"Pieces control will not hold: their parts did not join into JSON matching their hash."`
	// Missing are pieces a body of the batch named, or its manifest named,
	// that control does not hold: that body is not kept, and the runner
	// sends the piece's parts again.
	Missing []string `json:"missing,omitempty" doc:"Pieces a body named that control does not hold; that body was not kept."`
}

// Recorder is the control plane's record, for a runner's turn.
type Recorder interface {
	AppendOnce(e event.Event) (bool, error)
	// AppendOnceAll stores a batch in one transaction, none of it when an
	// event names a call another turn claimed (store.ErrCallOfAnotherTurn).
	AppendOnceAll(evs []event.Event) ([]bool, error)
	CallSession(exchange string) (session string, found bool, err error)
	OtherTurns(exchange, session, turn string) (bool, error)
	Continuation(session string) (store.Continuation, error)
	TurnText(session, turn string) (prompt, reply string, found bool, err error)
	// Turns lists turns as the record holds them: a turn's start and end,
	// for how long a command line's turn ran (queue.SpanReader).
	Turns(q store.TurnQuery) (store.TurnList, error)
	// ApprovalEvents are every approval.requested and approval.decided, oldest
	// first: the decision read (decision.go) derives a held approval's state
	// from them.
	ApprovalEvents() ([]event.Event, error)
	// Applied is a workspace's applied state, folded from the record, its one
	// owner: the queue reads it for apply, preview, discard and update.
	Applied(ws ids.WorkspaceID) (applied.State, error)
	// CostOfTurns is what the turns named have cost, for the queue's cost
	// cap (queue.CostReader).
	CostOfTurns(turns []string) (float64, error)
	// Workspace is a workspace as control's record holds it: its folder, for
	// a runner's turn.started and run.started (record).
	Workspace(id ids.WorkspaceID) (store.Workspace, bool, error)
	// WorkspaceUsedAfter says whether the workspace was used after a record
	// seq, for a put-away (queue.ActivityReader).
	WorkspaceUsedAfter(ws ids.WorkspaceID, after int64) (bool, error)
	// OpenHoldsOfTurn are the runs of a turn the record saw start and not end
	// (closeOpenRuns).
	OpenHoldsOfTurn(turn string) ([]store.OpenHold, error)
	// Made says AgentBus made the session (queue.MadeReader): control puts
	// it on every turn job in an existing session.
	Made(session string) (bool, error)
	// TurnClosed says the turn's run has a run.ended: its child has exited, so
	// its token and stand-in no longer work (tokens.go), even while the runner
	// is still finishing the attempt.
	TurnClosed(session, turn string) (bool, error)
	// InTurn says a call is one of the turn's, in session, KeepCall and
	// KeepReply keep a call's bodies, and PieceBytes reads a kept piece by
	// its hash: for the bodies a runner sends of a turn on its tool's own
	// login (RecordBatch.Calls).
	InTurn(exchange, session, turn string) (bool, error)
	// ExchangeElsewhere says another turn, in any session, names the call.
	ExchangeElsewhere(exchange, session, turn string) (bool, error)
	KeepCall(c body.Call) error
	KeepReply(r body.Reply) error
	PieceBytes(hash string) ([]byte, bool, error)
	// KeepPiece keeps a joined piece when its bytes, as sent, hash to hash:
	// with control's credentials hidden, under their own hash, and hash
	// reads them (PieceBytes). It waits apart until a body uses it.
	KeepPiece(hash string, b []byte) (bool, error)
	// ForgetSent lets go of the joined pieces a kept body used, by the
	// hashes they were sent under: the body's content is kept with it, and
	// its manifest is a transport copy, never kept.
	ForgetSent(hashes []string) error
	Finder
}

func (s *Server) record(w http.ResponseWriter, r *http.Request, rn queue.Runner) {
	if s.cfg.Record == nil {
		fail(w, http.StatusNotFound, "this service keeps no record")
		return
	}
	var b RecordBatch
	if !decode(r, &b) || len(b.Events) > MaxBatch || len(b.Parts)+len(b.Bodies) > MaxBatch || !validParts(b.Parts) || !validBodies(b.Bodies) {
		fail(w, http.StatusBadRequest, "the body must be one JSON object with number, at most 500 events and at most 500 parts and bodies, each part whole and each body a call or reply by hash")
		return
	}
	if !validEventPiece(b) {
		fail(w, http.StatusBadRequest, "an event_piece is a hash, its batch holds no other event, and its event_parts, at most 500, are its own")
		return
	}
	// The attempt this runner ran, current or ended: a runner sends its
	// attempt's record until control has it all, a call that ended after
	// the attempt did included (runner/outbox.go). Each event is stored
	// once (AppendOnce), so a batch sent again stores nothing twice.
	// After the attempt ended, control holds the turn's run and its end
	// (closeOpenRuns): only a call's events are still the runner's to add
	// (late), and the rest of a batch is not stored.
	j, a, err := s.cfg.Queue.CurrentAttempt(rn.ID, r.PathValue("id"), b.Number)
	late := false
	if errors.Is(err, queue.ErrStale) {
		j, a, err = s.cfg.Queue.Ran(rn.ID, r.PathValue("id"), b.Number)
		late = true
	}
	if err != nil {
		s.queueError(w, err)
		return
	}
	turn := j.Turn
	folder := ""
	if w, ok, err := s.cfg.Record.Workspace(queue.CopyKey(j.Spec.Workspace, j.Session)); err == nil && ok {
		folder = w.Folder
	}
	// A turn on its tool's own login was recorded by the runner's gateway,
	// its plan readings too; control's relay never saw it (own.go). Read
	// from what the attempt's start decided, never decided again.
	own := a.OwnLogin
	// Only such a turn's calls are the runner's to keep on control: every
	// other call went through control's relay, which kept it itself.
	if !own && len(b.Parts)+len(b.Bodies) > 0 {
		fail(w, http.StatusBadRequest, "only a turn on its tool's own login sends its calls' bodies")
		return
	}
	// A plan reading is of the turn's own tool only: a runner names no other
	// tool's plan on this turn (TestRunnerPlanUsageRefused).
	ownTool := ""
	if own {
		if sp, why := s.agentOf(j); why == "" {
			ownTool = sp.Harness
		}
	}
	// An event in parts (protocol 19) is joined first (eventjoin.go): while
	// its piece is not whole it is no event, and the answer says the part
	// control needs next, the same while it has no room for it; once whole,
	// it is the batch's one event, taken as any other is. Its join keeps its
	// room until this request is answered below 500, the store having taken
	// the event or the batch refused; a 5xx keeps the decoded event for the
	// next try, which sends no part again (eventJoins.done). The same parts
	// after the store took it are answered as held (the answer was lost).
	var pieced *event.Event
	if b.EventPiece != "" {
		step := s.joins.add(a.ID, b.EventPiece, b.EventParts, partsNow())
		if step.stored {
			writeJSON(w, http.StatusOK, RecordAck{Held: []string{b.EventPiece}})
			return
		}
		if step.whole == nil {
			writeJSON(w, http.StatusOK, RecordAck{Next: map[string]int{b.EventPiece: step.next}})
			return
		}
		s.joins.store.Lock()
		defer s.joins.store.Unlock()
		sw := &statusOf{ResponseWriter: w}
		w = sw
		defer func() { s.joins.done(step.whole, sw.status, partsNow()) }()
		ev, err := s.joins.decode(step.whole)
		if err != nil {
			fail(w, http.StatusBadRequest, "the event's parts did not join into JSON matching its hash")
			return
		}
		pieced, b.Events = &ev, []json.RawMessage{nil}
	}
	evs := make([]event.Event, 0, len(b.Events))
	for _, raw := range b.Events {
		var e event.Event
		bad := false
		if pieced != nil {
			e = *pieced
		} else {
			bad = json.Unmarshal(raw, &e) != nil
		}
		// A probe of the run has no turn and names the run instead
		// (event.Event Run): the job's turn either way.
		if bad || e.ID == "" || e.Kind == "" || len(e.Kind) > 64 || turn == "" || e.Session == "" ||
			(e.Turn != turn && (e.Turn != "" || e.Run != turn || !e.Probe)) {
			fail(w, http.StatusBadRequest, "every event needs an id, a kind, a session, and the job's turn as turn, or as run on a probe")
			return
		}
		// Only a kind a runner writes for its turn is taken: anything else
		// (control's own record, a program's x.* kinds, a kind added later)
		// is refused until it is listed in RunnerKinds.
		if !RunnerKinds[e.Kind] && !(own && e.Kind == event.PlanUsage) {
			fail(w, http.StatusBadRequest, string(e.Kind)+" is not an event a runner sends")
			return
		}
		if e.Kind == event.PlanUsage {
			// The runner's reading of its own login: control names the
			// runner, and no connect of its own is the reading's.
			if e.Plan == nil || !harness.AccountShape(e.Plan.Account) || e.Plan.Subscription == "" || e.Plan.Subscription != ownTool {
				fail(w, http.StatusBadRequest, "a plan.usage needs plan, of the turn's own tool, and its account is absent or 64 hex digits")
				return
			}
			p := *e.Plan
			p.Runner, p.Connection = rn.MachineID(), ""
			e.Plan = &p
		}
		if late && e.Exchange == "" {
			continue
		}
		e.Seq, e.Folder = 0, ""
		// Identity comes from control's job even before a start arrives.
		e.AgentID, e.Origin, e.Message = j.Spec.AgentID, jobOrigin(j), j.Links.Message
		// The API key the turn's request was started with (carried down the
		// tree, queue/keyof.go), or none: never what the runner sent.
		e.KeyID, e.KeyName = j.Links.KeyID, j.Links.KeyName
		// The turn's policy, from its job (PolicyOf), never the runner's.
		e.Policy = PolicyOf(j).Mode
		// A call is priced by control at API prices, a call on the tool's
		// own login (a subscription) too: the runner's cost is not taken.
		s.prices.Stamp(&e)
		if e.Kind == event.TurnStarted || e.Kind == event.RunStarted {
			e.Folder = folder
		}
		// Why the turn runs its model is the job's (queue.ModelSourceOf),
		// on its start only, never the runner's word.
		e.ModelSource = ""
		if e.Kind == event.TurnStarted {
			e.ModelSource = queue.ModelSourceOf(j)
		}
		evs = append(evs, e)
	}
	// One rule: every event is of the session control assigned the job.
	// A turn job's is its session; a review's is the one control named
	// when it made the job (Links.ReviewSession), never one the runner
	// names. Both are fixed when the job is made, so the check needs no
	// lock with the append. Any other job has no record to send.
	assigned := assignedSession(j)
	for _, e := range evs {
		if assigned == "" || e.Session != assigned {
			fail(w, http.StatusBadRequest, "every event must be of the session control assigned the attempt's job")
			return
		}
	}
	// A call is one turn's: a runner's model call event never names a call
	// another turn's events name, in any session, so it cannot make another
	// turn's call read as its own and keep a body under it (Codex
	// t_640640cb3ee6ed63 P1). The relay refuses such a call the same way
	// (OtherTurns). A probe of the run names no turn: it is checked as such.
	// This read answers early; the rule itself is the store's, kept in the
	// same transaction as the batch's events (store.AppendOnceAll), so two
	// batches at once cannot both claim a call (Codex t_a95d6b80727ee643 P1).
	for _, e := range evs {
		if e.Exchange == "" || (e.Kind != event.ModelRequested && e.Kind != event.ModelResponded) {
			continue
		}
		other, err := s.cfg.Record.ExchangeElsewhere(e.Exchange, e.Session, e.Turn)
		if err != nil {
			s.internal(w)
			return
		}
		if other {
			fail(w, http.StatusBadRequest, "a model call's event names a call of another turn")
			return
		}
	}
	// One rule binds every runner-written approval to the attempt that raised it:
	// control rewrites its id to <attempt>-<id> scoped to THIS authenticated
	// attempt (the path value, not anything in the event), whatever the runner
	// sent. So a forged or foreign id lands owned by the sender's own attempt,
	// not the one it named, and two attempts never share an id — cross-turn
	// allow or refuse, and duplicate-id reuse, are impossible by construction,
	// with no ownership lookup and no uniqueness check. Binding (not rejecting)
	// also keeps a legacy protocol-5 runner working: its raw ids are scoped
	// rather than refused, so its batch — the approval AND its run.ended —
	// is stored. A runner still never records an allow: a person's allow is
	// control's own, through the client API.
	attemptID := r.PathValue("id")
	for i := range evs {
		e := &evs[i]
		if e.Kind != event.ApprovalRequested && e.Kind != event.ApprovalDecided {
			continue
		}
		if e.Kind == event.ApprovalDecided && approvalAllowed(e.Text) {
			fail(w, http.StatusBadRequest, "a runner may not record an allow decision; a person allows through the approvals API")
			return
		}
		e.Approval = scopeToAttempt(attemptID, e.Approval)
	}
	for i := range evs {
		// The turn's end is stored after the calls the relay carried for it
		// are: a reader that sees the end sees all of them. One the relay
		// could not confirm leaves the turn marked unsettled, as the runner
		// marks one its own gateway could not.
		if e := &evs[i]; e.Kind == event.RunEnded && e.Turn != "" && !s.settle(e.Session, e.Turn) {
			e.Unsettled = true
		}
	}
	if s.storing != nil {
		s.storing()
	}
	stored, err := s.cfg.Record.AppendOnceAll(evs)
	if errors.Is(err, store.ErrCallOfAnotherTurn) {
		fail(w, http.StatusBadRequest, "a model call's event names a call of another turn")
		return
	}
	if err != nil {
		s.internal(w)
		return
	}
	n := 0
	for i, e := range evs {
		if stored[i] {
			n++
		}
		// A note the turn was given is delivered once its context.added is
		// in the record (queue/notes.go), whether this batch or an earlier
		// one stored it, so a batch sent again marks nothing new.
		if ids := event.NotesGiven(e); len(ids) > 0 {
			if err := s.cfg.Queue.NotesDelivered(j.Team, e.Session, e.Turn, ids); err != nil {
				s.internal(w)
				return
			}
		}
	}
	ack, err := s.keepBodies(a.ID, b, assigned, turn)
	if err != nil {
		s.internal(w)
		return
	}
	ack.Stored = n
	if pieced != nil {
		// Control is done with the event: in the record now or before, or,
		// in a batch after its attempt ended, dropped as such a batch's
		// events of no call are (late). The runner goes on past it either
		// way. (It is joined first: whether it names a call is inside it.)
		ack.held(b.EventPiece)
	}
	writeJSON(w, http.StatusOK, ack)
}

// statusOf notes the status a reply was written with.
type statusOf struct {
	http.ResponseWriter
	status int
}

func (s *statusOf) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusOf) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// validEventPiece says a batch's event in parts is well formed: a hash, no
// other event in the batch, and at most MaxBatch parts, each whole and of
// that piece.
func validEventPiece(b RecordBatch) bool {
	if b.EventPiece == "" {
		return len(b.EventParts) == 0
	}
	if !validHash(b.EventPiece) || len(b.Events) > 0 || len(b.EventParts) > MaxBatch || !validParts(b.EventParts) {
		return false
	}
	for _, p := range b.EventParts {
		if p.Hash != b.EventPiece || p.Count*PartSize > event.MaxEventBytes {
			return false
		}
	}
	return true
}

// validParts says each part is one of its piece: a hash, a place within
// 1 to MaxParts parts, and PartSize bytes, or 1 to PartSize for the last.
func validParts(ps []RecordPart) bool {
	for _, p := range ps {
		if !validHash(p.Hash) || p.Count < 1 || p.Count > MaxParts || p.Index < 0 || p.Index >= p.Count {
			return false
		}
		if n := len(p.Bytes); n > PartSize || (p.Index < p.Count-1 && n != PartSize) || n == 0 {
			return false
		}
	}
	return true
}

// validBodies says each body is a call or a reply named by a hash.
func validBodies(bs []RecordBody) bool {
	for _, b := range bs {
		if (b.Kind != BodyCall && b.Kind != BodyReply) || !validHash(b.Hash) || b.Exchange == "" {
			return false
		}
	}
	return true
}

func validHash(h string) bool {
	if len(h) != 64 {
		return false
	}
	for _, c := range h {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// keepBodies keeps the bodies of a batch, after its events. Its parts first:
// each piece is joined in order (parts.go) and held under its hash only when
// the joined bytes are JSON that hash to it (store.KeepPiece hides control's
// own credentials in what it keeps). Then its bodies, each kept only when
// control holds its manifest and every piece that names; one it lacks is
// named in the answer's missing. A body is kept only for a call the record
// names as the turn's (InTurn) and no other turn's (ExchangeElsewhere), so a
// runner keeps nothing under another turn's call.
//
// Once the batch's bodies are kept, the joined pieces they used are let go
// (ForgetSent): the call and reply rows hold their content, and the
// manifests and whole tops are transport copies, read here once. They go
// after the last body, not after each, so two bodies of one batch that
// share a piece both find it.
func (s *Server) keepBodies(attempt string, b RecordBatch, session, turn string) (ack RecordAck, err error) {
	if err := s.joinParts(attempt, b.Parts, &ack); err != nil {
		return ack, err
	}
	var used []string
	defer func() {
		if err == nil {
			err = s.cfg.Record.ForgetSent(used)
		}
	}()
	ours := func(exchange string) (bool, error) {
		if session == "" {
			return false, nil
		}
		if other, err := s.cfg.Record.ExchangeElsewhere(exchange, session, turn); err != nil || other {
			return false, err
		}
		return s.cfg.Record.InTurn(exchange, session, turn)
	}
	// held reads the pieces hs names; one control lacks goes in Missing.
	held := func(hs ...string) (got [][]byte, all bool, err error) {
		all = true
		for _, h := range hs {
			b, found, err := s.cfg.Record.PieceBytes(h)
			if err != nil {
				return nil, false, err
			}
			if !found {
				all = false
				if !slices.Contains(ack.Missing, h) {
					ack.Missing = append(ack.Missing, h)
				}
			}
			got = append(got, b)
		}
		return got, all, nil
	}
	for _, bd := range b.Bodies {
		in, err := ours(bd.Exchange)
		if err != nil {
			return ack, err
		}
		if !in {
			continue
		}
		m, found, err := held(bd.Hash)
		if err != nil {
			return ack, err
		}
		if !found {
			continue
		}
		// A manifest that is not one, or names a piece by no hash, is
		// refused for good: the runner gives up the body (CodeRabbit).
		bad := func() { ack.refuse(bd.Hash) }
		switch bd.Kind {
		case BodyCall:
			var cm CallManifest
			if json.Unmarshal(m[0], &cm) != nil {
				bad()
				continue
			}
			tops, ok := topHashes(cm)
			if !ok {
				bad()
				continue
			}
			hs := slices.Clone(tops)
			for _, p := range cm.Pieces {
				hs = append(hs, p.Hash)
			}
			if slices.ContainsFunc(hs, func(h string) bool { return !validHash(h) }) {
				bad()
				continue
			}
			got, all, err := held(hs...)
			if err != nil {
				return ack, err
			}
			if !all {
				continue
			}
			var top []byte
			if cm.Top != "" {
				top = got[0]
			} else {
				top = joinTopParts(cm.TopParts, got[:len(tops)])
				if !json.Valid(top) {
					bad()
					continue
				}
			}
			n := len(tops)
			pieces := make([]body.Piece, len(cm.Pieces))
			for i, p := range cm.Pieces {
				pieces[i] = body.Piece{Kind: p.Kind, Label: p.Label, JSON: got[n+i]}
			}
			if err := s.cfg.Record.KeepCall(body.Call{Exchange: bd.Exchange, Session: session, Vendor: cm.Vendor, Time: cm.Time, Size: cm.Size,
				Request: body.Request{Top: top, Pieces: pieces}}); err != nil {
				return ack, err
			}
			used = append(append(used, bd.Hash), hs...)
		case BodyReply:
			var rm ReplyManifest
			if json.Unmarshal(m[0], &rm) != nil || !validHash(rm.Message) {
				bad()
				continue
			}
			got, all, err := held(rm.Message)
			if err != nil {
				return ack, err
			}
			if !all {
				continue
			}
			if err := s.cfg.Record.KeepReply(body.Reply{Exchange: bd.Exchange, Status: rm.Status, Stop: rm.Stop, Time: rm.Time, Message: got[0]}); err != nil {
				return ack, err
			}
			used = append(used, bd.Hash, rm.Message)
		}
	}
	return ack, nil
}

// topHashes is the pieces a call manifest's top names, in order: the whole
// top (protocol 13), or the pieces among its parts (14). ok is false for a
// manifest that names neither or both, or a part that is both text and a
// piece.
func topHashes(cm CallManifest) (hs []string, ok bool) {
	switch {
	case cm.Top != "" && len(cm.TopParts) == 0:
		return []string{cm.Top}, true
	case cm.Top == "" && len(cm.TopParts) > 0:
		for _, p := range cm.TopParts {
			if p.Hash == "" {
				continue
			}
			if p.Text != "" {
				return nil, false
			}
			hs = append(hs, p.Hash)
		}
		return hs, true
	}
	return nil, false
}

// joinTopParts is the top a manifest's parts make: each part's text, or the
// bytes of the piece it names, got in the order topHashes named them.
func joinTopParts(parts []TopPart, got [][]byte) []byte {
	var out []byte
	k := 0
	for _, p := range parts {
		if p.Hash == "" {
			out = append(out, p.Text...)
			continue
		}
		out = append(out, got[k]...)
		k++
	}
	return out
}

// RunnerLostText is what the person reads when a turn's runner stopped
// answering mid-turn, so the turn ended with no result: plain words that say
// what to do next (his call, 2026-11-23).
const RunnerLostText = "The runner stopped answering; send the turn again."

// CloseLost stores run.ended, unsettled, for each hold the record has
// open whose turn's attempt lease ran out. Its runner stopped
// during the turn, so nothing else closes it: the cockpit would show the
// turn running, and the session would take no next turn. A turn whose
// attempt ended by a finish has its open runs closed by the finisher, before
// the job ends (closeOpenRuns): between the two, every run control saw start
// ends there. It is what store.CloseStaleHolds does at start for an engine's
// own turns.
//
// CloseLost reads every turn ever lost. The service's sweep, which runs it
// every second, keeps a LostCloser instead, which reads only what changed
// since it last looked.
func CloseLost(q *queue.Queue, st *store.Store, now time.Time) (int, error) {
	var c LostCloser
	return c.Close(q, st, now)
}

// LostCloser is CloseLost for a sweep that runs again and again. It reads
// the queue and the record only past two marks, never every run's start and
// end, and it finds every open run of a lost turn from those two alone:
//
//   - The turns the queue lost past its end-number mark (queue.LostTurns, a
//     few rows): each one's open runs are read (store.OpenHoldsOfTurn) after
//     the record's last seq is taken, so they include every run.started
//     stored up to that seq.
//   - The turns that had a run.started stored past its record mark, up to
//     that same seq (store.RunsStartedBetween), each asked whether it was
//     lost: a start the record route checked while the attempt was current
//     and stored after the turn was read above.
//
// So a run.started is seen either by its turn's read, or by the next look
// at the starts stored since. Both marks move only once every close of the
// look has been stored, so a close that fails is tried again by the next
// sweep, from the record and the queue, whoever else comes back. The marks
// are the only memory; the zero value reads every lost turn once, so a new
// process rebuilds them from the queue and the record.
type LostCloser struct {
	mark  int64 // the next job end number to read
	seq   int64 // the record seq read up to
	ready bool  // seq was taken by an earlier look
}

// LostRecord is what a LostCloser reads of the record and writes to it.
type LostRecord interface {
	Last() int64
	RunsStartedBetween(lo, hi int64) ([]string, error)
	lostRecord
}

// Close is CloseLost past c's marks. It stores run.ended for each open hold
// of a lost turn and moves the marks past what it read.
func (c *LostCloser) Close(q *queue.Queue, rec LostRecord, now time.Time) (int, error) {
	seq := rec.Last()
	lost, next, err := q.LostTurns(c.mark)
	if err != nil {
		return 0, err
	}
	var turns []string
	seen := map[string]bool{}
	for _, l := range lost {
		if !seen[l.Turn] {
			seen[l.Turn] = true
			turns = append(turns, l.Turn)
		}
	}
	if c.ready && seq > c.seq {
		started, err := rec.RunsStartedBetween(c.seq, seq)
		if err != nil {
			return 0, err
		}
		var ask []string
		for _, t := range started {
			if !seen[t] {
				ask = append(ask, t)
			}
		}
		if len(ask) > 0 {
			gone, err := q.Lost(ask)
			if err != nil {
				return 0, err
			}
			for _, t := range ask {
				if gone[t] {
					seen[t] = true
					turns = append(turns, t)
				}
			}
		}
	}
	n := 0
	for _, t := range turns {
		k, err := closeLostRuns(rec, t, now)
		n += k
		if err != nil {
			return n, err
		}
	}
	c.mark, c.seq, c.ready = next, seq, true
	return n, nil
}

// lostRecord is what closeLostRuns needs of the record.
type lostRecord interface {
	OpenHoldsOfTurn(turn string) ([]store.OpenHold, error)
	AppendOnce(e event.Event) (bool, error)
}

// closeLostRuns stores run.ended, unsettled and failed, for each run of a
// lost turn that the record holds open, and says how many it stored. The
// store keeps one run.ended per run, so a run closed twice is closed once.
func closeLostRuns(rec lostRecord, turn string, now time.Time) (int, error) {
	holds, err := rec.OpenHoldsOfTurn(turn)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, h := range holds {
		stored, err := rec.AppendOnce(event.Event{ID: queue.NewID("evt_"), Kind: event.RunEnded, Time: now,
			Session: h.Session, Turn: h.Turn, Hold: h.Hold, Unsettled: true, State: store.RunFailed,
			Error: RunnerLostText})
		if err != nil {
			return n, err
		}
		if stored {
			n++
		}
	}
	return n, nil
}
