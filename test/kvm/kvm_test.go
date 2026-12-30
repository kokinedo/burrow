//go:build linux

// Package kvm holds the integration tests. They boot real Firecracker
// microVMs and are skipped unless BURROW_KVM=1 is set.
package kvm

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/burrow/internal/firecracker"
	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/sandbox"
)

type env struct {
	t    *testing.T
	home string
	hv   *firecracker.Hypervisor
	m    *sandbox.Manager
}

func home() string {
	if h := os.Getenv("BURROW_HOME"); h != "" {
		return h
	}
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".burrow")
}

func setup(t *testing.T, tweak func(*sandbox.Config)) *env {
	t.Helper()
	if os.Getenv("BURROW_KVM") != "1" {
		t.Skip("set BURROW_KVM=1 to run tests that boot real microVMs")
	}
	h := home()
	fcfg := firecracker.DefaultConfig(h)
	fcfg.RunDir = filepath.Join(h, "run-test")
	if os.Getenv("BURROW_JAILER") == "1" {
		fcfg.Jailer = filepath.Join(h, "bin", "jailer")
		fcfg.JailUID, fcfg.JailGID = 64000, 64000
	}
	fcfg.Restore = os.Getenv("BURROW_RESTORE") // "", "uffd" or "file"
	hv, err := firecracker.New(fcfg)
	if err != nil {
		t.Fatalf("hypervisor: %v", err)
	}
	hv.Sweep()
	cfg := sandbox.Config{Hypervisor: hv, SnapshotDir: filepath.Join(h, "snapshots-test"), MaxSandboxes: 80, MaxTotalMiB: 80 * 256}
	if tweak != nil {
		tweak(&cfg)
	}
	m, err := sandbox.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, home: h, hv: hv, m: m}
	t.Cleanup(func() {
		m.Close()
		e.assertNoLeaks(fcfg.RunDir, cfg.SnapshotDir)
	})
	return e
}

type result struct {
	out, err string
	st       proto.ExitStatus
}

func collect() (*bytes.Buffer, *bytes.Buffer, sandbox.Sink) {
	var mu sync.Mutex
	var o, e bytes.Buffer
	return &o, &e, func(stream string, data []byte) {
		mu.Lock()
		defer mu.Unlock()
		if stream == sandbox.Stderr {
			e.Write(data)
		} else {
			o.Write(data)
		}
	}
}

func (e *env) exec(id string, timeout time.Duration, argv ...string) result {
	e.t.Helper()
	o, er, sink := collect()
	st, err := e.m.Exec(context.Background(), id, sandbox.ExecOptions{Argv: argv, Timeout: timeout}, sink)
	if err != nil {
		e.t.Fatalf("exec %v: %v", argv, err)
	}
	return result{o.String(), er.String(), st}
}

func (e *env) sh(id, script string) result {
	e.t.Helper()
	return e.exec(id, 30*time.Second, "/bin/sh", "-c", script)
}

func (e *env) py(id, code string) result {
	e.t.Helper()
	o, er, sink := collect()
	st, err := e.m.Run(context.Background(), id, code, 60*time.Second, sink)
	if err != nil {
		e.t.Fatalf("run: %v", err)
	}
	return result{o.String(), er.String(), st}
}

func (e *env) create(opts sandbox.CreateOptions) sandbox.Info {
	e.t.Helper()
	info, err := e.m.Create(context.Background(), opts)
	if err != nil {
		e.t.Fatalf("create: %v", err)
	}
	return info
}

func TestColdBootAndExec(t *testing.T) {
	e := setup(t, nil)
	sb := e.create(sandbox.CreateOptions{Cold: true})
	t.Logf("cold boot ready in %.1f ms, phases %+v", sb.ReadyMs, sb.Phases)

	r := e.sh(sb.ID, "echo hello from $(uname -r); id -u; echo oops >&2; exit 3")
	if !strings.HasPrefix(r.out, "hello from 6.1.") || !strings.Contains(r.out, "\n1000\n") {
		t.Errorf("stdout = %q", r.out)
	}
	if r.err != "oops\n" || r.st.Code != 3 {
		t.Errorf("stderr = %q, status = %+v", r.err, r.st)
	}
	r = e.exec(sb.ID, 0, "python3", "-c", "import sys; print(sys.version_info[:2]); print(6*7)")
	if !strings.Contains(r.out, "42") || r.st.Code != 0 {
		t.Errorf("python: %+v", r)
	}
	r = e.exec(sb.ID, 0, "/no/such/binary")
	if r.st.Code != 127 {
		t.Errorf("missing binary: %+v", r)
	}
}
