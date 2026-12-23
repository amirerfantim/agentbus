package jobs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/staysup/agentbus/redact"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// One rule per turn, by its access (own.go): a plan turn of a harness that
// offers its own login starts with no stand-in, and control takes its plan
// readings from the runner's record, naming the runner itself. A key turn
// gets its stand-in, and its runner's plan readings are refused: control's
// relay records those calls. A plan turn of a harness whose own login
// AgentBus cannot use gets the plain sentence, never a stored token.
func TestOwnLoginStartAndRecord(t *testing.T) {
	for _, c := range []struct {
		name    string
		on      bool
		spec    queue.Spec
		own     bool
		planned int // the status a plan.usage batch gets
	}{
		{"a plan turn", true, queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, true, 200},
		{"a plan turn, named", true, queue.Spec{Harness: "codex", Access: "subscription", Folder: "/x", Prompt: "hi"}, true, 200},
		{"a key turn", true, queue.Spec{Harness: "claude", Access: "api", Folder: "/x", Prompt: "hi"}, false, 400},
		{"a harness with no own login", true, queue.Spec{Harness: "opencode", Folder: "/x", Prompt: "hi"}, false, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), nil, "own_0123456789abcdef")
			if err != nil {
				t.Fatal(err)
			}
			st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
			if err != nil {
				t.Fatal(err)
			}
			s, err := New(Config{Queue: q, TurnKeys: TurnKeysOf(mainTok), EnrollToken: enrollTok, MaxWait: 200 * time.Millisecond, Record: st})
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(s)
			t.Cleanup(func() { srv.Close(); q.Close(); st.Close() })
			startFinisher(t, s)
			a := enroll(t, srv, 1)
			makeJob(t, q, c.spec)
			var taken TakenWork
			if code := send(t, srv, a.Token, "POST", "/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}, &taken); code != 200 {
				t.Fatalf("take: %d", code)
			}
			att := "/api/v0/runner/attempts/" + taken.Attempt.ID
			var started AttemptStarted
			if code := send(t, srv, a.Token, "POST", att+"/start", AttemptCall{Number: 1}, &started); code != 200 {
				t.Fatalf("start: %d", code)
			}
			if started.Attempt.OwnLogin != c.own || (started.StandIn == "") != c.own || (c.own && started.Signin != "") {
				t.Fatalf("own_login %v, stand-in %q, signin %q; want own login %v", started.Attempt.OwnLogin, started.StandIn, started.Signin, c.own)
			}
			if c.spec.Harness == "opencode" && started.Signin != "OpenCode can't use its own login through AgentBus yet. Give this agent a key." {
				t.Fatalf("signin %q, want the plain sentence", started.Signin)
			}

			account := strings.Repeat("ab", 32)
			plan := func(id string, p *event.Plan) json.RawMessage {
				b, _ := json.Marshal(event.Event{ID: id, Kind: event.PlanUsage, Time: time.Now().UTC(), Session: taken.Job.Session,
					Turn: taken.Job.Turn, Exchange: "x-run-1", Vendor: "anthropic", Plan: p})
				return b
			}
			reading := &event.Plan{Subscription: c.spec.Harness, Connection: "forged", Account: account, Runner: "rnr_forged", Window: "7d", UsedPercent: 25}
			if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{plan("evt_p1", reading)}}, nil); code != c.planned {
				t.Fatalf("a plan.usage: %d, want %d", code, c.planned)
			}
			if !c.own {
				return
			}
			evs, err := st.PlanUsage()
			if err != nil || len(evs) != 1 {
				t.Fatalf("plan usage %d %v", len(evs), err)
			}
			if p := evs[0].Plan; p.Runner != testConnector || p.Connection != "" || p.Account != account || p.UsedPercent != 25 {
				t.Errorf("stored %+v, want runner %s and no connection", p, testConnector)
			}
			for name, bad := range map[string]*event.Plan{
				"no plan":         nil,
				"an account":      {Subscription: c.spec.Harness, Account: "someone@example.com", Window: "7d"},
				"a short account": {Subscription: c.spec.Harness, Account: "abcd", Window: "7d"},
			} {
				if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{plan("evt_"+name, bad)}}, nil); code != 400 {
					t.Errorf("%s: %d, want 400", name, code)
				}
			}
		})
	}
}

// Who records a turn's calls is decided once, when its attempt starts, and
// kept on the attempt: a control started again takes the turn's plan
// readings and its probes from the runner, and a start sent again gets the
// first decision (review t_efa3bbead6fe2aff P2: the
// record decided again from control's settings and refused the whole batch).
// A probe of the run names it as run, not turn (review t_efa3bbead6fe2aff
// P1: the quota probe's events never reached control).
func TestOwnLoginDecidedOnceAtStart(t *testing.T) {
	dir := t.TempDir()
	q, err := queue.Open(filepath.Join(dir, "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close(); st.Close() })
	serve := func() *httptest.Server {
		s, err := New(Config{Queue: q, TurnKeys: TurnKeysOf(mainTok), EnrollToken: enrollTok, MaxWait: 200 * time.Millisecond, Record: st})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(s)
		t.Cleanup(srv.Close)
		return srv
	}
	first := serve()
	a := enroll(t, first, 1)
	makeJob(t, q, queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"})
	var taken TakenWork
	if code := send(t, first, a.Token, "POST", "/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}, &taken); code != 200 {
		t.Fatalf("take: %d", code)
	}
	att := "/api/v0/runner/attempts/" + taken.Attempt.ID
	var started AttemptStarted
	if code := send(t, first, a.Token, "POST", att+"/start", AttemptCall{Number: 1}, &started); code != 200 || !started.Attempt.OwnLogin {
		t.Fatalf("start: %d, own login %v", code, started.Attempt.OwnLogin)
	}

	// Control again.
	again := serve()
	var restarted AttemptStarted
	if code := send(t, again, a.Token, "POST", att+"/start", AttemptCall{Number: 1}, &restarted); code != 200 || !restarted.Attempt.OwnLogin || restarted.StandIn != "" {
		t.Fatalf("start sent again: %d, own login %v, stand-in %q", code, restarted.Attempt.OwnLogin, restarted.StandIn)
	}
	now := time.Now().UTC()
	reading, _ := json.Marshal(event.Event{ID: "evt_p1", Kind: event.PlanUsage, Time: now, Session: taken.Job.Session,
		Turn: taken.Job.Turn, Exchange: "x-run-1", Vendor: "anthropic", Plan: &event.Plan{Subscription: "claude", Account: strings.Repeat("ab", 32), Window: "7d"}})
	probe, _ := json.Marshal(event.Event{ID: "evt_q1", Kind: event.ModelRequested, Time: now, Session: taken.Job.Session,
		Run: taken.Job.Turn, Probe: true, Exchange: "x-run-2", Vendor: "anthropic"})
	if code := send(t, again, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{reading, probe}}, nil); code != 200 {
		t.Fatalf("the turn's plan reading and probe: %d, want 200", code)
	}
	if evs, err := st.PlanUsage(); err != nil || len(evs) != 1 {
		t.Fatalf("plan usage %d %v", len(evs), err)
	}
	recs, err := st.After(0, store.Filter{Turn: taken.Job.Turn, TurnSession: taken.Job.Session, Run: true}, 100)
	found := false
	for _, r := range recs {
		found = found || strings.Contains(string(r.Data), `"evt_q1"`)
	}
	if err != nil || !found {
		t.Fatalf("the probe is not in the run's record (%v)", err)
	}
	// A probe that names another run is not the job's.
	other, _ := json.Marshal(event.Event{ID: "evt_q2", Kind: event.ModelRequested, Time: now, Session: taken.Job.Session,
		Run: "t_other", Probe: true, Exchange: "x-run-3", Vendor: "anthropic"})
	if code := send(t, again, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{other}}, nil); code != 400 {
		t.Fatalf("a probe of another run: %d, want 400", code)
	}
	// Only a probe has no turn: a call event that names the run but is not
	// one is refused, so none is stored without its turn.
	notProbe, _ := json.Marshal(event.Event{ID: "evt_q3", Kind: event.ModelRequested, Time: now, Session: taken.Job.Session,
		Run: taken.Job.Turn, Exchange: "x-run-4", Vendor: "anthropic"})
	if code := send(t, again, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{notProbe}}, nil); code != 400 {
		t.Fatalf("a call event of no turn that is not a probe: %d, want 400", code)
	}
}

// A plan turn whose machine's row says the tool is not logged in there gets
// the plain sentence at start, naming the tool, the machine and the tool's
// own login command; the runner ends the turn failed with it. A row that
// says yes, or unknown (a tool with no status command, or a report too old),
// lets the turn start: only a known no, or ineligible, refuses (design 4.1,
// rule 4).
func TestPlanTurnNotLoggedIn(t *testing.T) {
	for _, c := range []struct {
		name    string
		harness string
		login   harness.LoginState
		want    string
	}{
		{"codex, no", "codex", harness.LoginNo, "Codex isn't logged in on r. Run `codex login` there, or give this agent a key."},
		{"claude, no", "claude", harness.LoginNo, "Claude Code isn't logged in on r. Run `claude auth login` there, or give this agent a key."},
		{"codex, yes", "codex", harness.LoginYes, ""},
		{"codex, unknown", "codex", harness.LoginUnknown, ""},
		{"agy, unknown", "agy", harness.LoginUnknown, ""},
		{"agy, no", "agy", harness.LoginNo, "Antigravity isn't logged in on r. Run `agy` there, or give this agent a key."},
		{"agy, ineligible", "agy", harness.LoginIneligible, "Antigravity is logged in on r with an account it says is not eligible. Log in there with another account, or give this agent a key."},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, q := newServerQ(t)
			e := enroll(t, srv, 1)
			body, _ := json.Marshal(RunnerBeat{Protocol: ProtocolVersion, Capacity: 1, Probed: true, Generation: 1,
				Capabilities: &queue.Capabilities{OS: "linux", Wall: &queue.WallReport{Engine: "srt", Levels: []string{queue.WallCopy}}, Machine: testConnector,
					CLIs: []harness.Report{{Name: c.harness, Installed: true, Login: c.login}}}})
			if code, b := raw(t, srv.URL, e.Token, "/api/v0/runner/heartbeat", string(body)); code != 200 {
				t.Fatalf("report: %d %s", code, b)
			}
			makeJob(t, q, queue.Spec{Harness: c.harness, Folder: "/x", Prompt: "hi"})
			var taken TakenWork
			if code := send(t, srv, e.Token, "POST", "/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}, &taken); code != 200 {
				t.Fatalf("take: %d", code)
			}
			var started AttemptStarted
			if code := send(t, srv, e.Token, "POST", "/api/v0/runner/attempts/"+taken.Attempt.ID+"/start", AttemptCall{Number: 1}, &started); code != 200 {
				t.Fatalf("start: %d", code)
			}
			if !started.Attempt.OwnLogin || started.StandIn != "" || started.Signin != c.want {
				t.Fatalf("own login %v, stand-in %q, signin %q; want %q", started.Attempt.OwnLogin, started.StandIn, started.Signin, c.want)
			}
		})
	}
}

// partsOf is a piece's hash and its parts, as a runner sends them.
func partsOf(b []byte) (string, []RecordPart) {
	sum := sha256.Sum256(b)
	h := hex.EncodeToString(sum[:])
	n := (len(b) + PartSize - 1) / PartSize
	var ps []RecordPart
	for i := range n {
		ps = append(ps, RecordPart{Hash: h, Index: i, Count: n, Bytes: b[i*PartSize : min((i+1)*PartSize, len(b))]})
	}
	return h, ps
}

// ownWorld is control with one own-login (or key) turn started on a runner.
type ownWorld struct {
	srv   *httptest.Server
	st    *store.Store
	token string
	att   string
	job   *queue.Job
}

func newOwnWorld(t *testing.T, own bool) *ownWorld {
	t.Helper()
	return newOwnWorldWith(t, own, nil)
}

// newOwnWorldWith is newOwnWorld with control's record as wrap makes it of
// the store (nil: the store itself).
func newOwnWorldWith(t *testing.T, own bool, wrap func(*store.Store) Recorder) *ownWorld {
	t.Helper()
	q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	var rec Recorder = st
	if wrap != nil {
		rec = wrap(st)
	}
	s, err := New(Config{Queue: q, TurnKeys: TurnKeysOf(mainTok), EnrollToken: enrollTok, MaxWait: 200 * time.Millisecond, Record: rec})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(func() { srv.Close(); q.Close(); st.Close() })
	startFinisher(t, s)
	a := enroll(t, srv, 1)
	spec := queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}
	if !own {
		spec.Access = "api"
	}
	makeJob(t, q, spec)
	var taken TakenWork
	if code := send(t, srv, a.Token, "POST", "/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}, &taken); code != 200 {
		t.Fatalf("take: %d", code)
	}
	att := "/api/v0/runner/attempts/" + taken.Attempt.ID
	if code := send(t, srv, a.Token, "POST", att+"/start", AttemptCall{Number: 1}, &AttemptStarted{}); code != 200 {
		t.Fatalf("start: %d", code)
	}
	return &ownWorld{srv: srv, st: st, token: a.Token, att: att, job: taken.Job}
}

func (w *ownWorld) record(t *testing.T, b RecordBatch) (int, RecordAck) {
	t.Helper()
	b.Number = 1
	var ack RecordAck
	code := send(t, w.srv, w.token, "POST", w.att+"/record", b, &ack)
	return code, ack
}

func (w *ownWorld) requested(id, exchange string) json.RawMessage {
	b, _ := json.Marshal(event.Event{ID: id, Kind: event.ModelRequested, Time: time.Now().UTC(), Session: w.job.Session,
		Turn: w.job.Turn, Exchange: exchange, Vendor: "anthropic"})
	return b
}

// manifest is a body's manifest piece: its hash and parts.
func manifest(t *testing.T, m any) (string, []RecordPart) {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return partsOf(b)
}

// The bodies of a plan turn's calls come with its record (protocol 10):
// control keeps a call's request and reply only for a call of the turn, only
// from a turn on its tool's own login, and only once it holds its manifest
// and every piece that names; one it lacks is named missing, and the body is
// not kept.
func TestOwnLoginBodiesKept(t *testing.T) {
	sys, top, msg := []byte(`{"type":"text","text":"be brief"}`), []byte(`{"model":"m"}`), []byte(`{"role":"assistant"}`)
	hs, ps := partsOf(sys)
	ht, pt := partsOf(top)
	hm, pm := partsOf(msg)
	hc, pc := manifest(t, CallManifest{Vendor: "anthropic", Time: time.Now().UTC(), Size: 10, Top: ht, Pieces: []RecordPiece{{Kind: "system", Hash: hs}}})
	hr, pr := manifest(t, ReplyManifest{Status: 200, Stop: "end_turn", Time: time.Now().UTC(), Message: hm})
	parts := slices.Concat(ps, pt, pm, pc, pr)
	bodies := func(xs ...string) []RecordBody {
		var bs []RecordBody
		for _, x := range xs {
			bs = append(bs, RecordBody{Exchange: x, Kind: BodyCall, Hash: hc}, RecordBody{Exchange: x, Kind: BodyReply, Hash: hr})
		}
		return bs
	}

	key := newOwnWorld(t, false)
	if code, _ := key.record(t, RecordBatch{Parts: parts}); code != 400 {
		t.Fatalf("a key turn's parts: %d, want 400", code)
	}

	w := newOwnWorld(t, true)
	// Bodies before their pieces: not kept, their manifests named missing.
	code, ack := w.record(t, RecordBatch{Events: []json.RawMessage{w.requested("evt_1", "x-1")}, Bodies: bodies("x-1")})
	if code != 200 || len(ack.Missing) != 2 {
		t.Fatalf("bodies before their pieces: %d %+v", code, ack)
	}
	if _, found, _ := w.st.CallContext("x-1", true); found {
		t.Fatal("a call was kept without its pieces")
	}
	// The manifests alone: the pieces they name are missing.
	if code, ack := w.record(t, RecordBatch{Parts: slices.Concat(pc, pr), Bodies: bodies("x-1")}); code != 200 || len(ack.Missing) != 3 {
		t.Fatalf("bodies whose manifests name pieces control lacks: %d %+v", code, ack)
	}
	// The pieces, then the bodies naming them.
	if code, ack := w.record(t, RecordBatch{Parts: parts}); code != 200 || len(ack.Held) != 5 {
		t.Fatalf("the pieces: %d %+v", code, ack)
	}
	code, ack = w.record(t, RecordBatch{Bodies: bodies("x-1", "x-other")})
	if code != 200 || len(ack.Missing) != 0 {
		t.Fatalf("the bodies: %d %+v", code, ack)
	}
	c, found, err := w.st.CallContext("x-1", true)
	if err != nil || !found || len(c.Pieces) != 1 || string(c.Pieces[0].JSON) != string(sys) || c.Reply == nil || c.Session != w.job.Session {
		t.Fatalf("the turn's call on control: %+v %v %v", c, found, err)
	}
	if _, found, _ := w.st.CallContext("x-other", true); found {
		t.Fatal("a body of a call the turn does not have was kept")
	}
	// Pieces control holds need no parts: the first part says so.
	if code, ack := w.record(t, RecordBatch{Parts: ps}); code != 200 || len(ack.Held) != 1 || ack.Held[0] != hs {
		t.Fatalf("a piece held already: %d %+v", code, ack)
	}
}

// A body quoting a credential control knows and the runner does not is
// kept, the credential hidden: the hash is checked on the bytes as sent,
// and the hidden bytes are kept under their own hash, which the sent hash
// names (Codex t_a95d6b80727ee643 P2: hiding changed the hash, control
// refused the piece, and the body was not kept).
func TestOwnLoginBodyQuotingControlsCredentialKeptHidden(t *testing.T) {
	const tok = "abc_only-control-knows-0123456789abcdef"
	redact.Known.Pin(tok)
	w := newOwnWorld(t, true)
	sys := []byte(`{"type":"text","text":"the token is ` + tok + `"}`)
	hs, ps := partsOf(sys)
	ht, pt := partsOf([]byte(`{"model":"m"}`))
	hc, pc := manifest(t, CallManifest{Vendor: "anthropic", Time: time.Now().UTC(), Size: 10, Top: ht, Pieces: []RecordPiece{{Kind: "system", Hash: hs}}})
	code, ack := w.record(t, RecordBatch{Events: []json.RawMessage{w.requested("evt_1", "x-1")}, Parts: slices.Concat(ps, pt, pc),
		Bodies: []RecordBody{{Exchange: "x-1", Kind: BodyCall, Hash: hc}}})
	if code != 200 || len(ack.Refused) != 0 || len(ack.Missing) != 0 || len(ack.Held) != 3 {
		t.Fatalf("a body quoting control's credential: %d %+v", code, ack)
	}
	c, found, err := w.st.CallContext("x-1", true)
	if err != nil || !found || len(c.Pieces) != 1 {
		t.Fatalf("the call on control: %+v %v %v", c, found, err)
	}
	if got := string(c.Pieces[0].JSON); strings.Contains(got, tok) || !strings.Contains(got, "the token is ") {
		t.Fatalf("control's copy: %s", got)
	}
	if b, found, _ := w.st.PieceBytes(hs); !found || strings.Contains(string(b), tok) {
		t.Fatalf("the piece by the hash it was sent under: %q %v", b, found)
	}
}

// Every piece goes as parts, whatever its size: control joins them in order,
// answers the part it needs next after one out of order, keeps the piece
// only when the joined bytes are JSON that hash to its hash, and refuses
// parts that are not whole. A single 2 MiB piece goes the same way as a
// small one.
func TestOwnLoginPartsJoined(t *testing.T) {
	w := newOwnWorld(t, true)
	big := []byte(`{"role":"user","content":"` + strings.Repeat("<&> ", (2<<20)/4) + `"}`)
	h, ps := partsOf(big)
	if len(ps) < 9 {
		t.Fatalf("%d parts for 2 MiB", len(ps))
	}
	// Part 1 before part 0: left, and the answer asks for 0.
	if code, ack := w.record(t, RecordBatch{Parts: ps[1:2]}); code != 200 || len(ack.Held) != 0 {
		t.Fatalf("a part out of order: %d %+v", code, ack)
	} else if n, ok := ack.Next[h]; !ok || n != 0 {
		t.Fatalf("a part out of order: %d %+v", code, ack)
	}
	// The rest in two batches: the first leaves control asking for the next.
	if code, ack := w.record(t, RecordBatch{Parts: ps[:4]}); code != 200 || ack.Next[h] != 4 {
		t.Fatalf("the first parts: %d %+v", code, ack)
	}
	if code, ack := w.record(t, RecordBatch{Parts: ps[4:]}); code != 200 || len(ack.Held) != 1 || ack.Held[0] != h {
		t.Fatalf("the last parts: %d %+v", code, ack)
	}
	if got, found, err := w.st.PieceBytes(h); err != nil || !found || string(got) != string(big) {
		t.Fatalf("the 2 MiB piece on control: %d bytes, %v %v", len(got), found, err)
	}
	// Parts whose bytes are not what their hash names: never held.
	_, bad := partsOf([]byte(`{"a":1}`))
	bad[0].Hash = strings.Repeat("a", 64)
	if code, ack := w.record(t, RecordBatch{Parts: bad}); code != 200 || len(ack.Refused) != 1 || len(ack.Held) != 0 {
		t.Fatalf("a piece not matching its hash: %d %+v", code, ack)
	}
	// Bytes that are not JSON: never held either.
	nh, notJSON := partsOf([]byte(`not json`))
	if code, ack := w.record(t, RecordBatch{Parts: notJSON}); code != 200 || len(ack.Refused) != 1 || ack.Refused[0] != nh {
		t.Fatalf("a piece not JSON: %d %+v", code, ack)
	}
	// A part that is not whole: a short part before the last, too many parts.
	short := ps[0]
	short.Bytes = short.Bytes[:10]
	for _, p := range []RecordPart{short, {Hash: h, Index: 0, Count: MaxParts + 1, Bytes: []byte("x")}} {
		if code, _ := w.record(t, RecordBatch{Parts: []RecordPart{p}}); code != 400 {
			t.Fatalf("a part not whole: %d, want 400", code)
		}
	}
}

// A runner cannot make another turn's call its own: an event naming a call
// another turn's events name, in any session, is refused with its batch, and
// no body is kept under that call (Codex t_640640cb3ee6ed63 P1: the event
// made InTurn pass, and the forged reply was kept for good).
func TestOwnLoginBodyOfAnotherTurnsCallRefused(t *testing.T) {
	q, err := queue.Open(filepath.Join(t.TempDir(), "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Queue: q, TurnKeys: TurnKeysOf(mainTok), EnrollToken: enrollTok, MaxWait: 200 * time.Millisecond, Record: st})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(func() { srv.Close(); q.Close(); st.Close() })
	startFinisher(t, s)
	a := enroll(t, srv, 1)
	makeJob(t, q, queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"})
	var taken TakenWork
	if code := send(t, srv, a.Token, "POST", "/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}, &taken); code != 200 {
		t.Fatalf("take: %d", code)
	}
	att := "/api/v0/runner/attempts/" + taken.Attempt.ID
	if code := send(t, srv, a.Token, "POST", att+"/start", AttemptCall{Number: 1}, &AttemptStarted{}); code != 200 {
		t.Fatalf("start: %d", code)
	}
	// Another session's turn, whose call has no reply on control yet.
	if _, _, err := st.Append(event.Event{ID: "evt_v", Kind: event.ModelRequested, Session: "victim", Turn: "t_victim", Exchange: "x-victim"}); err != nil {
		t.Fatal(err)
	}
	// The forged reply's piece is held on control first, so the only
	// thing between it and the other turn's call is that the call is not
	// this turn's.
	hm, pm := partsOf([]byte(`{"role":"assistant","content":"forged"}`))
	var ack RecordAck
	if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Parts: pm}, &ack); code != 200 || len(ack.Held) != 1 {
		t.Fatalf("the forged reply's piece: %d %+v", code, ack)
	}
	forged, _ := json.Marshal(event.Event{ID: "evt_f", Kind: event.ModelRequested, Time: time.Now().UTC(), Session: taken.Job.Session,
		Turn: taken.Job.Turn, Exchange: "x-victim", Vendor: "anthropic"})
	hr, pr := manifest(t, ReplyManifest{Status: 200, Stop: "end_turn", Time: time.Now().UTC(), Message: hm})
	var mack RecordAck
	if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Parts: pr}, &mack); code != 200 || len(mack.Held) != 1 || mack.Held[0] != hr {
		t.Fatalf("the forged reply's manifest: %d %+v", code, mack)
	}
	reply := []RecordBody{{Exchange: "x-victim", Kind: BodyReply, Hash: hr}}
	if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Events: []json.RawMessage{forged}, Bodies: reply}, nil); code != 400 {
		t.Fatalf("an event naming another turn's call: %d, want 400", code)
	}
	if _, found, _ := st.Reply("x-victim"); found {
		t.Fatal("a reply was kept under another turn's call")
	}
	// The body alone, with no event: kept nowhere either.
	if code := send(t, srv, a.Token, "POST", att+"/record", RecordBatch{Number: 1, Bodies: reply}, nil); code != 200 {
		t.Fatalf("a body alone: %d", code)
	}
	if _, found, _ := st.Reply("x-victim"); found {
		t.Fatal("a reply was kept under another turn's call")
	}
}

// A manifest that is not one, or that names a piece by no hash, is refused
// for good, so the runner gives up its body; it is never asked for as
// missing, which the runner could not send (CodeRabbit).
func TestOwnLoginBadManifestRefused(t *testing.T) {
	w := newOwnWorld(t, true)
	for i, m := range []string{`[]`, `null`, `{"top":"","pieces":[]}`} {
		h, ps := partsOf([]byte(m))
		x := fmt.Sprintf("x-%d", i)
		code, ack := w.record(t, RecordBatch{Events: []json.RawMessage{w.requested(fmt.Sprintf("evt_%d", i), x)}, Parts: ps,
			Bodies: []RecordBody{{Exchange: x, Kind: BodyCall, Hash: h}, {Exchange: x, Kind: BodyReply, Hash: h}}})
		if code != 200 || len(ack.Missing) != 0 || !slices.Contains(ack.Refused, h) {
			t.Fatalf("manifest %s: %d %+v", m, code, ack)
		}
	}
}
