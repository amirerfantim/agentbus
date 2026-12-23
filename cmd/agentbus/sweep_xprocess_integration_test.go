//go:build integration

package main

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/staysup/agentbus/proctag"
)

// The process sweep (0.6.16), across processes: control and a separate
// runner. A turn's end stops every process it started, one that left its
// tree included; a restarted runner stops what the record says ended; and a
// close stops what still runs in the copy. Nothing else is touched.

const (
	// detachStepEnv makes the test binary the middle of a double fork: it
	// starts a holder, writes the holder's pid to the file named, and exits.
	detachStepEnv = "ABTEST_DETACH_STEP"
	// holdEnv makes the test binary a holder: it runs until a signal ends
	// it. It is a Go binary, not one of Apple's: macOS 13 (Darwin 22.1.0,
	// 2026-12-10) leaves the environment of a platform binary such as
	// /bin/sleep or /bin/sh out of KERN_PROCARGS2, so a tag on one cannot
	// be read there. Node.js, Python and Go binaries, what the leftovers of
	// 12-08 and 12-10 were, read as tagged.
	holdEnv = "ABTEST_HOLD"
)

// detach starts a holder that has left every tree: the step starts in a
// session of its own, starts the holder and exits, so the holder has
// parent 1 and a session whose leader is gone. env is the holder's
// environment, or this process's when nil. It answers the holder's pid, or
// 0 when it could not start one.
func detach(pidFile string, env []string) int {
	exe, err := os.Executable()
	if err != nil {
		return 0
	}
	if env == nil {
		env = os.Environ()
	}
	step := exec.Command(exe)
	step.Env = append(append([]string{}, env...), detachStepEnv+"="+pidFile)
	step.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if step.Run() != nil {
		return 0
	}
	b, err := os.ReadFile(pidFile)
	if err != nil {
		return 0
	}
	pid, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	return pid
}

// detachStep is the middle of detach's double fork.
func detachStep(pidFile string) {
	exe, err := os.Executable()
	if err != nil {
		os.Exit(1)
	}
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, detachStepEnv+"=") {
			env = append(env, kv)
		}
	}
	holder := exec.Command(exe)
	holder.Env = append(env, holdEnv+"=1")
	if holder.Start() != nil {
		os.Exit(1)
	}
	if os.WriteFile(pidFile+".tmp", []byte(strconv.Itoa(holder.Process.Pid)), 0o600) != nil || os.Rename(pidFile+".tmp", pidFile) != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

// hold runs until a signal ends the process.
func hold() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGUSR2)
	for {
		<-c
	}
}

// tagged starts a detached holder carrying tag, as a turn's leftover would,
// and stops it when the test ends.
func tagged(t *testing.T, tag ...string) int {
	t.Helper()
	var env []string
	for _, kv := range ownEnv(t).Environ() {
		if !strings.HasPrefix(kv, "AGENTBUS_") {
			env = append(env, kv)
		}
	}
	pid := detach(filepath.Join(t.TempDir(), "holder.pid"), append(env, tag...))
	if pid == 0 {
		t.Fatal("the holder did not start")
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	waitFor(t, "the holder to read as tagged", func() bool {
		ps, _ := proctag.List()
		for _, p := range ps {
			if p.PID == pid {
				return true
			}
		}
		return false
	})
	return pid
}

// sweepRunner is a runner process the test stops and starts again on the
// same data folder, as a restart does.
type sweepRunner struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func (x *xproc) startSweepRunner(t *testing.T, home, folder string) *sweepRunner {
	t.Helper()
	return x.startSweepRunnerVia(t, x.base, home, folder)
}

// startSweepRunnerVia is startSweepRunner reaching control at server, such
// as a proxy in front of it.
func (x *xproc) startSweepRunnerVia(t *testing.T, server, home, folder string) *sweepRunner {
	t.Helper()
	env := append(ownEnv(t).Environ(), runnerFolderEnv(home),
		"PATH="+fakeAgentDir(t)+string(os.PathListSeparator)+ownEnv(t).Getenv("PATH"),
		"ABTEST_FAKE_AGENT=1", "ANTHROPIC_BASE_URL=", "OPENAI_BASE_URL=", "CODEX_HOME="+t.TempDir())
	env = append(env, x.agentEnv...)
	cmd := exec.Command(x.bin, "runner", "-server", server, "-name", "far", "-folder", folder, "-replay=false")
	cmd.Env = env
	// A group of its own, so kill reaches the runner itself: on Linux, not
	// root, cmd is the parent outside the runner's namespace, and the
	// runner its child (userns_linux.go).
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	rn := &sweepRunner{cmd: cmd, done: make(chan struct{})}
	ready := make(chan struct{})
	go func() {
		defer close(rn.done)
		sc := bufio.NewScanner(stderr)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		once := false
		for sc.Scan() {
			t.Logf("[runner] %s", sc.Text())
			if !once && reRunnerReady.MatchString(sc.Text()) {
				once = true
				close(ready)
			}
		}
	}()
	t.Cleanup(rn.stop)
	select {
	case <-ready:
	case <-rn.done:
		t.Fatal("the runner exited before it was ready")
	}
	return rn
}

// kill stops the runner hard, as a crash or SIGKILL does, and waits for it.
// It signals the runner's whole group: on Linux, not root, the process
// started is only the parent outside the runner's namespace, and SIGKILL to
// it alone reaches the runner as SIGTERM (Pdeathsig), which stops it
// cleanly and ends its turns (found 2026-12-23: the saved tree's test then
// found no tree to sweep). The turns' agents start in sessions of their
// own, so the group holds none of them.
func (rn *sweepRunner) kill() {
	_ = syscall.Kill(-rn.cmd.Process.Pid, syscall.SIGKILL)
	<-rn.done
	_ = rn.cmd.Wait()
}

// stop stops the runner and waits for it. A second stop does nothing.
func (rn *sweepRunner) stop() {
	_ = rn.cmd.Process.Signal(syscall.SIGTERM)
	<-rn.done
	_ = rn.cmd.Wait()
}

func TestXProcProcessSweep(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	if err := os.WriteFile(filepath.Join(folder, "notes.md"), []byte("notes\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pids := t.TempDir()
	x := &xproc{t: t, bin: agentbusBinary(t), serverHome: t.TempDir()}
	loginFake(t)
	addr := x.spawn(t, "server", []string{"server", "-listen", "127.0.0.1:0", "-replay=false"},
		append(ownEnv(t).Environ(), "AGENTBUS_HOME="+x.serverHome), reListening)
	x.base, x.tok = "http://"+addr, readToken(t, x.serverHome)
	x.setAgentEnv("ABTEST_FAKE_DETACH="+pids,
		`ABTEST_FAKE_STDOUT={"type":"result","session_id":"sweep","result":"done"}`)
	home := t.TempDir()
	signInRunner(t, x.base, x.tok, home, "far")
	rn := x.startSweepRunner(t, home, folder)
	x.waitFolders(1)
	f := x.folders()[0]

	// workspace makes a workspace on the folder, a session in it, and runs
	// one turn there to its end. It answers the workspace and the turn.
	workspace := func(sandbox bool) (ws, turn string) {
		t.Helper()
		code, raw := x.post("/api/v0/workspaces", map[string]any{"machine": f.Machine, "folder_ref": f.Ref, "mode": modeWord(sandbox)})
		var w struct {
			Workspace string `json:"workspace"`
		}
		if code != 201 || json.Unmarshal(raw, &w) != nil {
			t.Fatalf("workspace: %d %s", code, raw)
		}
		code, raw = x.post("/api/v0/sessions", map[string]any{"workspace": w.Workspace})
		var s struct {
			Session string `json:"session"`
		}
		if code != 201 || json.Unmarshal(raw, &s) != nil {
			t.Fatalf("session: %d %s", code, raw)
		}
		code, st := x.startTurnX(map[string]any{"session": s.Session, "agent": "claude", "prompt": "work"})
		if code/100 != 2 {
			t.Fatalf("turn: %d %+v", code, st)
		}
		waitFor(t, "the turn to finish", func() bool { return x.turnState(st.Turn) == "completed" })
		return w.Workspace, st.Turn
	}

	// A turn's end stops what it left running, though it left the turn's
	// tree: the agent's environment carried the turn's tag (the pid file is
	// named by it), and so did the holder.
	ws0, turn := workspace(false)
	// The agent carried its workspace's tag too, which a close sweeps by.
	if b, err := os.ReadFile(filepath.Join(pids, turn+".ws")); err != nil || string(b) != ws0 {
		t.Fatalf("the agent's %s: %q (%v), want %q", proctag.Workspace, b, err, ws0)
	}
	b, err := os.ReadFile(filepath.Join(pids, turn+".pid"))
	if err != nil {
		t.Fatalf("the agent left no holder under its turn's tag: %v", err)
	}
	holder, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	if holder == 0 {
		t.Fatalf("the holder's pid file reads %q", b)
	}
	t.Cleanup(func() { _ = syscall.Kill(holder, syscall.SIGKILL) })
	// At once, not after a wait: the runner stops what the turn left before
	// it reports the turn's end. A wait would also pass by the runner's
	// periodic sweep from the record, a minute later, and so would not show
	// the turn's own end stopping it (checked 2026-12-10 with the turn's
	// sweep switched off: the holder ended only at the next record sweep).
	if alive(holder) {
		t.Fatalf("the turn's holder (pid %d) outlived its turn", holder)
	}

	// A restarted runner stops what the record says ended on it: a process
	// still tagged with the ended turn, as one a runner stopped too hard to
	// sweep would be. A process of a turn its control never ran is left.
	rn.stop()
	left := tagged(t, proctag.Env(turn, "")...)
	stranger := tagged(t, proctag.Env("t_0000000000000000", "")...)
	rn = x.startSweepRunner(t, home, folder)
	waitFor(t, "the restarted runner to stop the ended turn's process", func() bool { return !alive(left) })
	logged := func(line string) bool {
		b, _ := os.ReadFile(filepath.Join(stateOf(home), "logs", "service.log"))
		return strings.Contains(string(b), line)
	}
	// The log line follows the stop: Stop returns once the process is gone.
	waitFor(t, "the restarted runner to log its sweep of the ended turn", func() bool { return logged("runner.sweep stopped=1 turns=1") })
	if !alive(stranger) {
		t.Fatal("the runner stopped a process of a turn it never ran")
	}

	// A close stops what still runs in its copy, by the workspace's tag, and
	// nothing tagged with another workspace.
	ws, _ := workspace(true)
	inCopy := tagged(t, proctag.Env("", ws)...)
	elsewhere := tagged(t, proctag.Env("", "ws_0000000000000000")...)
	x.closeWorkspace(ws)
	waitFor(t, "the close to stop the copy's process", func() bool { return !alive(inCopy) })
	waitFor(t, "the runner to log the close's sweep", func() bool { return logged("runner.sweep workspace=" + ws + " stopped=1") })
	if !alive(elsewhere) || !alive(stranger) {
		t.Fatal("a close stopped a process of another workspace or turn")
	}
}
