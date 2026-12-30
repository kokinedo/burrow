//go:build linux

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/kokinedo/burrow/client"
	"github.com/kokinedo/burrow/internal/api"
	"github.com/kokinedo/burrow/internal/firecracker"
	"github.com/kokinedo/burrow/internal/sandbox"
)

// TemplatePrelude is what the template snapshot has already done before any
// sandbox is handed out: the interpreter is up and common modules are loaded.
const TemplatePrelude = "import json, math, os, re, sys, time, random, statistics, collections, itertools, functools"

func burrowHome() string {
	if h := os.Getenv("BURROW_HOME"); h != "" {
		return h
	}
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".burrow")
}

type hostOpts struct {
	jailer       bool
	restore      string // "", "uffd" or "file"
	runDir       string
	maxSandboxes int
	memMiB       int
	logLevel     slog.Level
}

func newManager(o hostOpts) (*sandbox.Manager, *firecracker.Hypervisor, error) {
	home := burrowHome()
	fcfg := firecracker.DefaultConfig(home)
	if o.runDir != "" {
		fcfg.RunDir = filepath.Join(home, o.runDir)
	}
	if o.jailer {
		if os.Geteuid() != 0 {
			return nil, nil, errors.New("-jailer needs root: the jailer creates namespaces, a chroot and cgroups before dropping privileges")
		}
		fcfg.Jailer = filepath.Join(home, "bin", "jailer")
		fcfg.JailUID, fcfg.JailGID = 64000, 64000
	}
	fcfg.Restore = o.restore
	if fcfg.Restore == "" {
		fcfg.Restore = os.Getenv("BURROW_RESTORE")
	}
	hv, err := firecracker.New(fcfg)
	if err != nil {
		return nil, nil, fmt.Errorf("%w\n(run `make assets rootfs` first; BURROW_HOME=%s)", err, home)
	}
	if n := hv.Sweep(); n > 0 {
		slog.Warn("removed microVMs left behind by a previous run", "count", n)
	}
	if o.maxSandboxes == 0 {
		o.maxSandboxes = 64
	}
	if o.memMiB == 0 {
		o.memMiB = 256
	}
	// Snapshots default to the same filesystem as the run directory so
	// they can be hard-linked into each VM directory (required under the
	// jailer). BURROW_SNAPSHOT_DIR can point somewhere else, e.g. a tmpfs.
	snapDir := filepath.Join(home, "snapshots"+strings.TrimPrefix(o.runDir, "run"))
	if d := os.Getenv("BURROW_SNAPSHOT_DIR"); d != "" {
		snapDir = filepath.Join(d, "burrow-snapshots"+strings.TrimPrefix(o.runDir, "run"))
	}
	m, err := sandbox.New(sandbox.Config{
		Hypervisor:    hv,
		SnapshotDir:   snapDir,
		MaxSandboxes:  o.maxSandboxes,
		DefaultMemMiB: o.memMiB,
		MaxTotalMiB:   o.maxSandboxes * o.memMiB,
		Logger:        slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: o.logLevel})),
	})
	return m, hv, err
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8103", "listen address")
	jailer := fs.Bool("jailer", false, "run every VMM under the Firecracker jailer (needs root)")
	noTemplate := fs.Bool("no-template", false, "do not build the template snapshot; every create is a cold boot")
	restore := fs.String("restore", "", "restore backend: uffd or file (default: uffd when permitted, else file)")
	max := fs.Int("max-sandboxes", 64, "maximum concurrent sandboxes")
	mem := fs.Int("mem", 256, "default guest memory in MiB")
	if err := fs.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("BURROW_TOKEN")
	if host, _, _ := net.SplitHostPort(*addr); token == "" && host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return errors.New("refusing to listen on a non-loopback address without BURROW_TOKEN: this API runs arbitrary code")
	}
	m, hv, err := newManager(hostOpts{jailer: *jailer, restore: *restore, maxSandboxes: *max, memMiB: *mem, logLevel: slog.LevelInfo})
	if err != nil {
		return err
	}
	defer m.Close()
	slog.Info("restore backend", "backend", hv.RestoreBackend())
	if !*noTemplate {
		t := time.Now()
		snap, err := m.Warm(ctx, TemplatePrelude)
		if err != nil {
			return fmt.Errorf("build template snapshot: %w", err)
		}
		slog.Info("template snapshot ready", "id", snap.ID, "mib", snap.Bytes>>20, "took", time.Since(t).Round(time.Millisecond))
	}
	srv := &http.Server{Addr: *addr, Handler: (&api.Server{M: m, Token: token}).Handler(), ReadHeaderTimeout: 10 * time.Second}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	slog.Info("burrow listening", "addr", ln.Addr().String(), "jailer", *jailer, "auth", token != "")
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down: destroying all sandboxes")
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
	return nil
}

// localServer starts an in-process manager and API on a loopback port.
func localServer(ctx context.Context, jailer bool) (*client.Client, func(), map[string]string, error) {
	m, _, err := newManager(hostOpts{jailer: jailer, runDir: "run-demo", logLevel: slog.LevelWarn})
	if err != nil {
		return nil, nil, nil, err
	}
	if _, err := m.Warm(ctx, TemplatePrelude); err != nil {
		m.Close()
		return nil, nil, nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		m.Close()
		return nil, nil, nil, err
	}
	srv := &http.Server{Handler: (&api.Server{M: m}).Handler()}
	go func() { _ = srv.Serve(ln) }()
	stop := func() {
		_ = srv.Close()
		m.Close()
	}
	return client.New("http://"+ln.Addr().String(), ""), stop, hostInfo(), nil
}

// hostInfo describes the machine the numbers were measured on.
func hostInfo() map[string]string {
	info := map[string]string{}
	read := func(p string) string { b, _ := os.ReadFile(p); return strings.TrimSpace(string(b)) }
	info["host_kernel"] = read("/proc/sys/kernel/osrelease")
	for _, line := range strings.Split(read("/proc/cpuinfo"), "\n") {
		if v, ok := strings.CutPrefix(line, "model name"); ok {
			info["cpu"] = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v), ":"))
			break
		}
	}
	info["host_cpus"] = fmt.Sprint(strings.Count(read("/proc/cpuinfo"), "processor\t"))
	for _, line := range strings.Split(read("/proc/meminfo"), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "MemTotal:" {
			info["host_mem_kb"] = f[1]
		}
	}
	if strings.Contains(strings.ToLower(info["host_kernel"]), "microsoft") {
		info["virtualization"] = "nested: KVM inside a WSL2 utility VM on Windows (Hyper-V)"
	} else if strings.Contains(read("/proc/cpuinfo"), " hypervisor ") {
		info["virtualization"] = "nested: KVM inside another hypervisor"
	} else {
		info["virtualization"] = "bare metal KVM"
	}
	if out, err := exec.Command(filepath.Join(burrowHome(), "bin", "firecracker"), "--version").Output(); err == nil {
		info["firecracker"] = strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	}
	if fi, err := os.Stat(filepath.Join(burrowHome(), "rootfs.ext4")); err == nil {
		info["rootfs"] = fmt.Sprintf("Alpine 3.21 + Python 3.12, %d MiB ext4 image, read-only, shared", fi.Size()>>20)
	}
	info["guest_kernel"] = "6.1.155 (Firecracker CI build)"
	return info
}
