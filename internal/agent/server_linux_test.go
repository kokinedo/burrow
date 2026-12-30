//go:build linux

package agent

import (
	"encoding/json"
	"io"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
)

// These tests run the real agent server on the host, unprivileged and without
// cgroups, over an in-memory connection. They cover the protocol and process
// handling; the cgroup paths are covered by the KVM tests.

type reply struct {
	out, err string
	exit     *proto.ExitStatus
	reply    []byte
	fail     string
}

func call(t *testing.T, s *Server, req proto.Request) (net.Conn, <-chan reply) {
	t.Helper()
	host, guest := net.Pipe()
	go s.Handle(guest)
	if err := proto.WriteJSON(host, proto.FrameRequest, req); err != nil {
		t.Fatal(err)
	}
	ch := make(chan reply, 1)
	go func() {
		var r reply
		defer func() { ch <- r }()
		for {
			ft, p, err := proto.ReadFrame(host)
			if err != nil {
				if err != io.EOF && r.fail == "" {
					r.fail = err.Error()
				}
				return
			}
			switch ft {
			case proto.FrameStdout:
				r.out += string(p)
			case proto.FrameStderr:
				r.err += string(p)
			case proto.FrameExit:
				r.exit = &proto.ExitStatus{}
				_ = json.Unmarshal(p, r.exit)
				return
			case proto.FrameReply:
				r.reply = p
				return
			case proto.FrameError:
				r.fail = string(p)
				return
			}
		}
	}()
	return host, ch
}

func do(t *testing.T, s *Server, req proto.Request) reply {
	t.Helper()
	c, ch := call(t, s, req)
	defer c.Close()
	select {
	case r := <-ch:
		return r
	case <-time.After(20 * time.Second):
		t.Fatal("agent did not answer")
		return reply{}
	}
}

func testServer() *Server {
	s := NewServer("")
	s.Unprivileged = true
	return s
}

func sh(script string) proto.Request {
	return proto.Request{Op: proto.OpExec, Exec: &proto.ExecRequest{Argv: []string{"/bin/sh", "-c", script}}}
}

func TestExecStreamsAndReportsStatus(t *testing.T) {
	r := do(t, testServer(), sh("echo out; echo err >&2; exit 4"))
	if r.out != "out\n" || r.err != "err\n" || r.exit == nil || r.exit.Code != 4 {
		t.Fatalf("%+v exit=%+v", r, r.exit)
	}
}

func TestExecStdinAndEnv(t *testing.T) {
	req := sh("cat; echo $GREETING")
	req.Exec.Stdin = []byte("from stdin\n")
	req.Exec.Env = []string{"GREETING=hello"}
	if r := do(t, testServer(), req); r.out != "from stdin\nhello\n" {
		t.Fatalf("%+v", r)
	}
}

func TestExecMissingBinaryIs127(t *testing.T) {
	r := do(t, testServer(), proto.Request{Op: proto.OpExec, Exec: &proto.ExecRequest{Argv: []string{"/no/such/program"}}})
	if r.exit == nil || r.exit.Code != 127 || r.err == "" {
		t.Fatalf("%+v exit=%+v", r, r.exit)
	}
}

func TestExecTimeoutKillsProcessGroup(t *testing.T) {
	req := sh("sleep 30 & sleep 30")
	req.Exec.TimeoutMs = 200
	start := time.Now()
	r := do(t, testServer(), req)
	if r.exit == nil || !r.exit.TimedOut || r.exit.Signal != "SIGKILL" {
		t.Fatalf("exit=%+v", r.exit)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("took %v: the background child kept the exec alive", d)
	}
}

func TestExecOutputCap(t *testing.T) {
	req := sh("yes burrow")
	req.Exec.MaxOutput = 10_000
	r := do(t, testServer(), req)
	if r.exit == nil || !r.exit.Truncated || len(r.out) != 10_000 {
		t.Fatalf("len(out)=%d exit=%+v", len(r.out), r.exit)
	}
}

func TestHangupCancelsExec(t *testing.T) {
	marker := "burrow-cancel-test-" + time.Now().Format("150405.000000")
	c, _ := call(t, testServer(), sh("exec sleep 300 # "+marker))
	time.Sleep(200 * time.Millisecond)
	alive := func() bool { return exec.Command("pgrep", "-f", marker).Run() == nil }
	if !alive() {
		t.Skip("could not observe the child process (no pgrep?)")
	}
	c.Close() // the host hangs up
	deadline := time.Now().Add(5 * time.Second)
	for alive() {
		if time.Now().After(deadline) {
			t.Fatal("process survived the host closing the connection")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestBadRequests(t *testing.T) {
	s := testServer()
	for _, req := range []proto.Request{
		{Op: "nope"},
		{Op: proto.OpExec},
		{Op: proto.OpExec, Exec: &proto.ExecRequest{}},
		{Op: proto.OpReadFile, File: &proto.FileRequest{Path: "relative/path"}},
		{Op: proto.OpSessionRun, Session: &proto.SessionRequest{ID: "missing", Code: "1"}},
	} {
		if r := do(t, s, req); r.fail == "" {
			t.Errorf("%+v: expected an error frame, got %+v", req, r)
		}
	}
}

func TestFilesRoundTrip(t *testing.T) {
	s := testServer()
	path := t.TempDir() + "/sub/dir/file.bin"
	host, guest := net.Pipe()
	go s.Handle(guest)
	_ = proto.WriteJSON(host, proto.FrameRequest, proto.Request{Op: proto.OpWriteFile, File: &proto.FileRequest{Path: path}})
	payload := strings.Repeat("0123456789", 100_000) // 1 MB, several frames
	for off := 0; off < len(payload); off += 300_000 {
		end := min(off+300_000, len(payload))
		_ = proto.WriteFrame(host, proto.FrameData, []byte(payload[off:end]))
	}
	_ = proto.WriteFrame(host, proto.FrameEnd, nil)
	if ft, p, err := proto.ReadFrame(host); err != nil || ft != proto.FrameReply {
		t.Fatalf("write reply: %c %s %v", ft, p, err)
	}
	host.Close()

	host, guest = net.Pipe()
	go s.Handle(guest)
	_ = proto.WriteJSON(host, proto.FrameRequest, proto.Request{Op: proto.OpReadFile, File: &proto.FileRequest{Path: path}})
	var got []byte
	for {
		ft, p, err := proto.ReadFrame(host)
		if err != nil {
			t.Fatal(err)
		}
		if ft == proto.FrameData {
			got = append(got, p...)
			continue
		}
		if ft != proto.FrameReply {
			t.Fatalf("unexpected frame %c: %s", ft, p)
		}
		break
	}
	if string(got) != payload {
		t.Fatalf("read back %d bytes, want %d", len(got), len(payload))
	}
}

func sessReq(op, code string, timeoutMs int64) proto.Request {
	return proto.Request{Op: op, Session: &proto.SessionRequest{ID: "t", Code: code, TimeoutMs: timeoutMs}}
}

func TestSessionKeepsStateAndSeparatesRuns(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	s := testServer()
	if r := do(t, s, sessReq(proto.OpSessionStart, "", 0)); r.fail != "" {
		t.Fatal(r.fail)
	}
	defer do(t, s, sessReq(proto.OpSessionStop, "", 0))
	// Starting again is a no-op, not an error.
	if r := do(t, s, sessReq(proto.OpSessionStart, "", 0)); r.fail != "" {
		t.Fatal(r.fail)
	}
	if r := do(t, s, sessReq(proto.OpSessionRun, "x = 20\nprint('set')", 0)); r.out != "set\n" || r.exit.Code != 0 {
		t.Fatalf("%+v %+v", r, r.exit)
	}
	// State persists; stdout and stderr are both complete before exit.
	r := do(t, s, sessReq(proto.OpSessionRun, "import sys, os\nprint(x + 22)\nsys.stderr.write('warn\\n')\nos.system('echo from-subprocess')", 0))
	if r.out != "42\nfrom-subprocess\n" || r.err != "warn\n" || r.exit.Code != 0 {
		t.Fatalf("%+v %+v", r, r.exit)
	}
	// An exception is a failed run, not a dead session, and the traceback
	// starts in the cell rather than in the kernel's own frame.
	r = do(t, s, sessReq(proto.OpSessionRun, "raise ValueError('nope')", 0))
	if r.exit.Code != 1 || !strings.Contains(r.err, "ValueError: nope") || strings.Contains(r.err, "burrow-kernel") {
		t.Fatalf("%+v %+v", r, r.exit)
	}
	if r = do(t, s, sessReq(proto.OpSessionRun, "import sys; sys.exit(7)", 0)); r.exit.Code != 7 {
		t.Fatalf("exit code: %+v", r.exit)
	}
	// Output that happens to contain marker-like bytes is passed through.
	r = do(t, s, sessReq(proto.OpSessionRun, "import sys\nsys.stdout.write('a\\x00\\x1eBURROW:zz\\n')", 0))
	if r.out != "a\x00\x1eBURROW:zz\n" {
		t.Fatalf("marker-like output mangled: %q", r.out)
	}
	if r = do(t, s, sessReq(proto.OpSessionRun, "print(x)", 0)); r.out != "20\n" {
		t.Fatalf("state lost: %+v", r)
	}
}

func TestSessionTimeoutInterruptsButKeepsState(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	s := testServer()
	do(t, s, sessReq(proto.OpSessionStart, "", 0))
	defer do(t, s, sessReq(proto.OpSessionStop, "", 0))
	do(t, s, sessReq(proto.OpSessionRun, "keep = 'still here'", 0))
	start := time.Now()
	r := do(t, s, sessReq(proto.OpSessionRun, "while True: pass", 300))
	if !r.exit.TimedOut || !strings.Contains(r.err, "KeyboardInterrupt") {
		t.Fatalf("%+v %+v", r, r.exit)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("interrupt was not prompt")
	}
	if r = do(t, s, sessReq(proto.OpSessionRun, "print(keep)", 0)); r.out != "still here\n" {
		t.Fatalf("session state lost after a timed-out cell: %+v", r)
	}
	// A cell that swallows the interrupt gets the session killed.
	r = do(t, s, sessReq(proto.OpSessionRun, "while True:\n    try:\n        while True: pass\n    except BaseException: pass", 200))
	if r.exit.Code != 137 || !r.exit.TimedOut {
		t.Fatalf("uninterruptible cell: %+v", r.exit)
	}
}
