//go:build integration

package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/staysup/agentbus/testwait"
)

// Sizes of the two replies a turn's agent gets: their text goes into the
// turn's model.responded events, one of 1.2 MB, past a proxy's 512 KiB, and
// one of 3 MB, past a whole record batch (runner.MaxRecordBatch).
const (
	bigReply1 = 1200 << 10
	bigReply2 = 3 << 20
)

// bigVendor is the model's API: the first two calls it answers get replies
// of bigReply1 and bigReply2 bytes of text, every later one a short reply.
func bigVendor(t *testing.T) *httptest.Server {
	t.Helper()
	var n atomic.Int32
	v := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		text := "hi"
		switch n.Add(1) {
		case 1:
			text = strings.Repeat("a", bigReply1)
		case 2:
			text = strings.Repeat("b", bigReply2)
		}
		io.WriteString(w, `{"type":"message","model":"claude-x","role":"assistant","content":[{"type":"text","text":"`+text+`"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`)
	}))
	t.Cleanup(v.Close)
	return v
}

// pieceProxy is a proxy in front of control: with limit set, a runner call
// whose body is over it is answered 413 in the proxy's own words, as
// nginx's client_max_body_size does (blob uploads pass, blobCall). With hold
// set, the record call that carries the hold-th batch of an event's parts
// closes reached, and waits for release: then it goes on to control when
// pass is true, or the connection closes with no answer.
type pieceProxy struct {
	srv     *httptest.Server
	limit   int64
	hold    int32
	pieces  atomic.Int32
	reached chan struct{}
	release chan bool
	once    sync.Once
}

func newPieceProxy(t *testing.T, control string, limit int64, hold int32) *pieceProxy {
	t.Helper()
	p := &pieceProxy{limit: limit, hold: hold, reached: make(chan struct{}), release: make(chan bool, 1)}
	u := mustURL(control)
	rp := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(u) }, FlushInterval: -1}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runnerCall := strings.HasPrefix(r.URL.Path, "/api/v0/runner/") && !blobCall(r.URL.Path)
		if runnerCall && p.limit > 0 && r.ContentLength > p.limit {
			io.Copy(io.Discard, r.Body)
			http.Error(w, "413 Request Entity Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		if runnerCall && p.hold > 0 && strings.HasSuffix(r.URL.Path, "/record") {
			b, _ := io.ReadAll(r.Body)
			r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(b)), int64(len(b))
			if bytes.Contains(b, []byte(`"event_piece"`)) && p.pieces.Add(1) == p.hold {
				p.once.Do(func() { close(p.reached) })
				if !<-p.release {
					if hj, ok := w.(http.Hijacker); ok {
						if c, _, err := hj.Hijack(); err == nil {
							c.Close()
						}
					}
					return
				}
			}
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

// bigReplies checks control's record of session holds the two big replies'
// model.responded events whole, each once, in the order the turn made them.
func bigReplies(t *testing.T, x *xproc, session string) {
	t.Helper()
	var sizes []int
	waitFor(t, "both big replies on control", func() bool {
		sizes = sizes[:0]
		for _, e := range x.events(session) {
			if e.Kind == "model.responded" && len(e.Text) > 1<<20 {
				sizes = append(sizes, len(e.Text))
			}
		}
		return len(sizes) >= 2
	})
	if len(sizes) != 2 || sizes[0] != bigReply1 || sizes[1] != bigReply2 {
		t.Fatalf("control holds the big replies %v, want [%d %d] whole, once each, in order", sizes, bigReply1, bigReply2)
	}
}

// bigTurn starts the turn of two big replies on folder, and answers it.
func bigTurn(t *testing.T, x *xproc) turnStart {
	t.Helper()
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine, "prompt": "big", "isolate": false})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("turn: %d %+v", code, st)
	}
	return st
}

// nextTurnStarts sends the session's next turn and waits for it to
// complete: nothing of the first is left that a turn waits for.
func nextTurnStarts(t *testing.T, x *xproc, session string) {
	t.Helper()
	code, st := x.startTurnX(map[string]any{"session": session, "agent": "claude", "prompt": "again"})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("the next turn: %d %+v", code, st)
	}
	if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
		t.Fatalf("the next turn ended %s (%s), want completed", state, why)
	}
}

// Events of 1.2 MB and 3 MB of a turn reach control whole, once each and in
// order, through a proxy with a body limit of 512 KiB and with no proxy at
// all (a runner on control's own machine takes the same route), and the
// session's next turn starts. They go in parts (jobs.RecordBatch
// EventPiece). (Before: an event over a whole batch was left out, with a log
// line only, and one over a proxy's limit stayed in the outbox, every next
// turn of its session failing.)
func TestXProcBigEventsReachControl(t *testing.T) {
	for name, limit := range map[string]int64{"through a proxy's body limit": 512 << 10, "with no proxy": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			x := startServerUpstream(t, bigVendor(t).URL, "claude")
			x.setAgentEnv("ABTEST_FAKE_CALL=2", "ABTEST_FAKE_STDOUT=done")
			server := x.base
			if limit > 0 {
				server = newPieceProxy(t, x.base, limit, 0).srv.URL
			}
			x.addRunnerVia(server, "far", t.TempDir())
			st := bigTurn(t, x)
			if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
				t.Fatalf("the turn ended %s (%s), want completed", state, why)
			}
			bigReplies(t, x, st.Session)
			nextTurnStarts(t, x, st.Session)
		})
	}
}

// Control restarts while a big event's parts go: what it joined is lost, it
// asks for part 0 again, and the event reaches it whole, once, in its place.
func TestXProcBigEventThroughARestartOfControl(t *testing.T) {
	t.Parallel()
	vendor := bigVendor(t)
	x := startServerEnv(t, []string{"AGENTBUS_TEST_UPSTREAM=" + vendor.URL}, "claude")
	x.setAgentEnv("ABTEST_FAKE_CALL=2", "ABTEST_FAKE_STDOUT=done")
	p := newPieceProxy(t, x.base, 0, 2)
	x.addRunnerVia(p.srv.URL, "far", t.TempDir())
	st := bigTurn(t, x)
	testwait.Recv2(t, "the second batch of an event's parts at the proxy", p.reached)
	x.whileStopped(func() {})
	p.release <- true
	if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
		t.Fatalf("the turn ended %s (%s), want completed", state, why)
	}
	bigReplies(t, x, st.Session)
	nextTurnStarts(t, x, st.Session)
}

// The runner stops hard (a crash) while a big event's parts go, and starts
// again on the same data folder: it goes on from the part control says, and
// the event reaches control whole, once, in its place.
func TestXProcBigEventThroughARestartOfTheRunner(t *testing.T) {
	t.Parallel()
	vendor := bigVendor(t)
	x := startServerUpstream(t, vendor.URL, "claude")
	x.setAgentEnv("ABTEST_FAKE_CALL=2", "ABTEST_FAKE_STDOUT=done")
	p := newPieceProxy(t, x.base, 0, 2)
	home, folder := t.TempDir(), t.TempDir()
	signInRunner(t, x.base, x.tok, home, "far")
	rn := x.startSweepRunnerVia(t, p.srv.URL, home, folder)
	x.waitFolders(1)
	st := bigTurn(t, x)
	testwait.Recv2(t, "the second batch of an event's parts at the proxy", p.reached)
	rn.kill()
	p.release <- false
	x.startSweepRunnerVia(t, p.srv.URL, home, folder)
	bigReplies(t, x, st.Session)
	nextTurnStarts(t, x, st.Session)
}
