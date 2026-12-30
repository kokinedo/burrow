//go:build linux

// Package firecracker drives Firecracker microVMs through the VMM's HTTP API
// on a unix socket. It implements vmm.Hypervisor.
//
// Every machine gets a private directory that is the VMM's working directory.
// All paths handed to Firecracker are relative names inside that directory
// (hard links to the shared kernel, root disk and snapshot files). Snapshots
// record those relative names, so a snapshot can be restored any number of
// times, concurrently, each in its own directory, and the same layout drops
// straight into a jailer chroot.
package firecracker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/vmm"
)

// Config locates the binaries and images.
type Config struct {
	Binary string // firecracker
	Kernel string // uncompressed vmlinux
	RootFS string // ext4 image, attached read-only and shared by all VMs
	RunDir string // parent of per-VM directories

	// Jailer, when set, launches every VMM through the Firecracker jailer:
	// chroot, pivot_root, fresh mount and PID namespaces, cgroup, and a
	// drop to JailUID/JailGID before the VMM starts.
	Jailer  string
	JailUID int
	JailGID int

	// Restore selects how restored guests get their memory: "uffd" (the
	// default) serves page faults from this process with userfaultfd,
	// "file" lets Firecracker map the memory file MAP_PRIVATE. See
	// uffd.go for the trade-off.
	Restore string
	// UffdChunkPages is how many 4 KiB pages are copied per fault.
	UffdChunkPages int

	// Console keeps the guest serial console and writes it to the VM log.
	// It is off by default: it slows boot and is a guest-writable channel.
	Console bool
	// LogLevel is passed to Firecracker (Error, Warning, Info, Debug).
	LogLevel string
}

// Hypervisor implements vmm.Hypervisor on Firecracker.
type Hypervisor struct {
	cfg Config
}

// New validates cfg and returns a Hypervisor.
func New(cfg Config) (*Hypervisor, error) {
	for name, p := range map[string]string{"firecracker binary": cfg.Binary, "kernel": cfg.Kernel, "rootfs": cfg.RootFS} {
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	if cfg.Jailer != "" {
		if _, err := os.Stat(cfg.Jailer); err != nil {
			return nil, fmt.Errorf("jailer: %w", err)
		}
		if cfg.JailUID == 0 || cfg.JailGID == 0 {
			return nil, errors.New("jailer requires a non-root JailUID and JailGID")
		}
	}
	switch cfg.Restore {
	case "":
		// Prefer uffd, but KVM faults are kernel-mode faults and Linux
		// only lets privileged processes handle those with userfaultfd.
		cfg.Restore = RestoreFile
		if uffdUsable() {
			cfg.Restore = RestoreUffd
		}
	case RestoreUffd, RestoreFile:
	default:
		return nil, fmt.Errorf("unknown restore backend %q (want %q or %q)", cfg.Restore, RestoreUffd, RestoreFile)
	}
	if cfg.UffdChunkPages <= 0 {
		cfg.UffdChunkPages = 64
	}
	if cfg.LogLevel == "" {
		cfg.LogLevel = "Warning"
	}
	if err := os.MkdirAll(cfg.RunDir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("KVM is not usable: %w", err)
	}
	f.Close()
	return &Hypervisor{cfg: cfg}, nil
}

// RestoreBackend reports which restore backend is in use.
func (h *Hypervisor) RestoreBackend() string { return h.cfg.Restore }

// uffdUsable reports whether a VMM started by this process may create a
// userfaultfd that handles kernel-mode faults.
func uffdUsable() bool {
	if os.Geteuid() == 0 {
		return true
	}
	if f, err := os.OpenFile("/dev/userfaultfd", os.O_RDWR, 0); err == nil {
		f.Close()
		return true
	}
	b, _ := os.ReadFile("/proc/sys/vm/unprivileged_userfaultfd")
	return strings.TrimSpace(string(b)) == "1"
}

// Sweep removes what a previous, crashed control plane left behind: VMM
// processes still running out of RunDir and their directories. It returns the
// number of directories removed.
func (h *Hypervisor) Sweep() int {
	n := 0
	for _, dir := range h.vmDirs() {
		if b, err := os.ReadFile(filepath.Join(dir, "vmm.pid")); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && pid > 1 {
				// Only kill it if it really is our VMM: PIDs get reused.
				if exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid)); err == nil && strings.Contains(filepath.Base(exe), "firecracker") {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		}
		h.removeDir(filepath.Base(dir))
		n++
	}
	return n
}

func (h *Hypervisor) vmDirs() []string {
	var out []string
	base := h.cfg.RunDir
	if h.cfg.Jailer != "" {
		base = filepath.Join(h.cfg.RunDir, filepath.Base(h.cfg.Binary))
	}
	entries, _ := os.ReadDir(base)
	for _, e := range entries {
		if e.IsDir() {
			d := filepath.Join(base, e.Name())
			if h.cfg.Jailer != "" {
				d = filepath.Join(d, "root")
			}
			out = append(out, d)
		}
	}
	return out
}

// dir returns the VMM working directory for id. Under the jailer this is the
// chroot the jailer builds: <base>/<exec-name>/<id>/root.
func (h *Hypervisor) dir(id string) string {
	if h.cfg.Jailer != "" {
		return filepath.Join(h.cfg.RunDir, filepath.Base(h.cfg.Binary), id, "root")
	}
	return filepath.Join(h.cfg.RunDir, id)
}

func (h *Hypervisor) removeDir(id string) {
	if h.cfg.Jailer != "" {
		_ = os.RemoveAll(filepath.Join(h.cfg.RunDir, filepath.Base(h.cfg.Binary), id))
		// The jailer creates a cgroup per VM and never removes it.
		_ = os.Remove(filepath.Join("/sys/fs/cgroup", jailCgroupParent, id))
		return
	}
	_ = os.RemoveAll(filepath.Join(h.cfg.RunDir, id))
}

const (
	jailCgroupParent = "burrow"
	// jailMemOverheadMiB is headroom for the VMM's own heap plus page
	// cache it is charged for while writing or mapping snapshot files.
	jailMemOverheadMiB = 128
)

// stage makes src visible inside the VM directory under name. A hard link
// costs nothing and works inside a chroot; a symlink is the fallback when the
// image lives on another filesystem (not usable with the jailer).
func (h *Hypervisor) stage(dir, src, name string) error {
	dst := filepath.Join(dir, name)
	if err := os.Link(src, dst); err == nil {
		return nil
	} else if h.cfg.Jailer != "" {
		return fmt.Errorf("stage %s: %w (the jailer needs images on the same filesystem as the run dir)", name, err)
	}
	abs, err := filepath.Abs(src)
	if err != nil {
		return err
	}
	return os.Symlink(abs, dst)
}

// Machine is one Firecracker process.
type Machine struct {
	h    *Hypervisor
	id   string
	dir  string
	cmd  *exec.Cmd
	http *http.Client
	done chan struct{}

	killOnce sync.Once
	phases   []vmm.Phase
	uffd     *uffdHandler
}

func (m *Machine) ID() string            { return m.id }
func (m *Machine) Done() <-chan struct{} { return m.done }
func (m *Machine) Timings() []vmm.Phase  { return m.phases }

// Dir returns the VMM working directory (useful for debugging and tests).
func (m *Machine) Dir() string { return m.dir }

// PID returns the VMM process ID.
func (m *Machine) PID() int { return m.cmd.Process.Pid }

func (m *Machine) phase(name string, since time.Time) time.Time {
	d := time.Since(since)
	m.phases = append(m.phases, vmm.Phase{Name: name, Duration: d, Ms: float64(d.Microseconds()) / 1000})
	return time.Now()
}

// start launches the VMM process and waits for its API socket.
func (h *Hypervisor) start(ctx context.Context, id string, memMiB int, stage func(dir string) error) (*Machine, error) {
	if id == "" || strings.ContainsAny(id, "/. ") {
		return nil, fmt.Errorf("invalid machine id %q", id)
	}
	dir := h.dir(id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	m := &Machine{h: h, id: id, dir: dir, done: make(chan struct{})}
	fail := func(err error) (*Machine, error) {
		_ = m.Kill()
		return nil, err
	}
	if m.cmd == nil {
		// Kill must work even if we never got as far as starting.
		m.cmd = &exec.Cmd{}
	}
	t := time.Now()
	if err := stage(dir); err != nil {
		h.removeDir(id)
		return nil, err
	}
	t = m.phase("stage_files", t)

	logf, err := os.OpenFile(filepath.Join(dir, "vmm.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		h.removeDir(id)
		return nil, err
	}
	var cmd *exec.Cmd
	fcArgs := []string{"--api-sock", "fc.sock", "--level", h.cfg.LogLevel}
	if h.cfg.Jailer != "" {
		if err := os.Chown(dir, h.cfg.JailUID, h.cfg.JailGID); err != nil {
			logf.Close()
			h.removeDir(id)
			return nil, err
		}
		_ = os.Chown(logf.Name(), h.cfg.JailUID, h.cfg.JailGID)
		args := []string{
			"--id", id,
			"--exec-file", h.cfg.Binary,
			"--uid", strconv.Itoa(h.cfg.JailUID),
			"--gid", strconv.Itoa(h.cfg.JailGID),
			"--chroot-base-dir", h.cfg.RunDir,
			"--cgroup-version", "2",
			"--parent-cgroup", jailCgroupParent,
			"--new-pid-ns",
			// Host-side ceilings on the VMM process itself. The guest
			// already cannot exceed its configured memory; these bound
			// the VMM if it is ever made to misbehave.
			"--cgroup", "pids.max=64",
			"--resource-limit", "no-file=256",
		}
		if memMiB > 0 {
			args = append(args, "--cgroup", fmt.Sprintf("memory.max=%d", int64(memMiB+jailMemOverheadMiB)<<20))
		}
		args = append(args, "--")
		cmd = exec.Command(h.cfg.Jailer, append(args, fcArgs...)...)
	} else {
		cmd = exec.Command(h.cfg.Binary, append(fcArgs, "--id", id)...)
		cmd.Dir = dir
	}
	// The log is capped: a guest must not be able to fill the host disk by
	// provoking VMM log lines or writing to its console.
	capped := &cappedWriter{w: logf, remaining: 1 << 20}
	cmd.Stdout, cmd.Stderr = capped, capped
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
		// If the control plane dies, the kernel kills the VMM. Without the
		// jailer this is a hard guarantee against leaked microVMs.
		Pdeathsig: syscall.SIGKILL,
	}
	if err := spawn(cmd); err != nil {
		logf.Close()
		h.removeDir(id)
		return nil, fmt.Errorf("start vmm: %w", err)
	}
	m.cmd = cmd
	go func() {
		_ = cmd.Wait()
		if h.cfg.Jailer != "" {
			// With --new-pid-ns the process we started is only the
			// jailer's parent half; follow the real VMM instead.
			pid := 0
			for i := 0; i < 100 && pid == 0; i++ {
				if pid = m.jailedPID(); pid == 0 {
					time.Sleep(20 * time.Millisecond)
				}
			}
			for pid > 0 && syscall.Kill(pid, 0) == nil {
				time.Sleep(20 * time.Millisecond)
			}
		}
		logf.Close()
		close(m.done)
	}()

	sock := filepath.Join(dir, "fc.sock")
	m.http = &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		},
		MaxIdleConns: 1,
	}}
	if err := m.waitAPI(ctx, sock); err != nil {
		return fail(err)
	}
	// Under --new-pid-ns the jailer forks, so cmd's PID is the jailer's
	// exited parent; the VMM's real PID is written to a file in the jail.
	_ = os.WriteFile(filepath.Join(dir, "vmm.pid"), []byte(strconv.Itoa(m.vmmPID())), 0o644)
	m.phase("vmm_api_ready", t)
	return m, nil
}

func (m *Machine) jailedPID() int {
	name := filepath.Base(m.h.cfg.Binary) + ".pid"
	if b, err := os.ReadFile(filepath.Join(m.dir, name)); err == nil {
		if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
			return pid
		}
	}
	return 0
}

func (m *Machine) vmmPID() int {
	if m.h.cfg.Jailer != "" {
		if pid := m.jailedPID(); pid > 0 {
			return pid
		}
	}
	if m.cmd.Process == nil {
		return 0
	}
	return m.cmd.Process.Pid
}

func (m *Machine) waitAPI(ctx context.Context, sock string) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.Dial("unix", sock)
		if err == nil {
			c.Close()
			return nil
		}
		select {
		case <-m.done:
			return fmt.Errorf("vmm exited during start-up: %s", m.logTail())
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("vmm API socket did not appear: %s", m.logTail())
		}
		time.Sleep(500 * time.Microsecond)
	}
}

func (m *Machine) logTail() string {
	b, _ := os.ReadFile(filepath.Join(m.dir, "vmm.log"))
	if len(b) > 600 {
		b = b[len(b)-600:]
	}
	return strings.TrimSpace(string(b))
}

func (m *Machine) call(ctx context.Context, method, path string, body any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://fc"+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.http.Do(req)
	if err != nil {
		return fmt.Errorf("firecracker %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("firecracker %s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

const vsockName = "v.sock"

// Restore backends.
const (
	RestoreUffd = "uffd"
	RestoreFile = "file"
)

// Boot implements vmm.Hypervisor: a cold boot from kernel and root disk.
func (h *Hypervisor) Boot(ctx context.Context, spec vmm.BootSpec) (vmm.Machine, error) {
	m, err := h.start(ctx, spec.ID, spec.MemMiB, func(dir string) error {
		if err := h.stage(dir, h.cfg.Kernel, "vmlinux"); err != nil {
			return err
		}
		return h.stage(dir, h.cfg.RootFS, "rootfs.ext4")
	})
	if err != nil {
		return nil, err
	}
	t := time.Now()
	// No network device is ever configured: the guest's only channel to
	// the outside is the vsock stream to the control plane.
	args := "reboot=k panic=1 pci=off nomodule random.trust_cpu=on i8042.noaux i8042.nomux i8042.nopnp i8042.dumbkbd root=/dev/vda ro init=/sbin/burrow-agent quiet loglevel=1"
	if h.cfg.Console {
		args = "console=ttyS0 " + args
	} else {
		args = "8250.nr_uarts=0 " + args
	}
	steps := []struct {
		path string
		body any
	}{
		{"/machine-config", map[string]any{"vcpu_count": spec.VCPUs, "mem_size_mib": spec.MemMiB, "smt": false}},
		{"/boot-source", map[string]any{"kernel_image_path": "vmlinux", "boot_args": args}},
		{"/drives/rootfs", map[string]any{"drive_id": "rootfs", "path_on_host": "rootfs.ext4", "is_root_device": true, "is_read_only": true}},
		{"/vsock", map[string]any{"guest_cid": 3, "uds_path": vsockName}},
		{"/entropy", map[string]any{}},
		{"/actions", map[string]any{"action_type": "InstanceStart"}},
	}
	for _, s := range steps {
		if err := m.call(ctx, http.MethodPut, s.path, s.body); err != nil {
			_ = m.Kill()
			return nil, err
		}
	}
	m.phase("configure_and_start", t)
	return m, nil
}

// Restore implements vmm.Hypervisor: start a VMM and load a snapshot into it.
// Either way the load does not read the memory file up front: guest pages are
// brought in on first access, by this process (uffd) or by the kernel from a
// MAP_PRIVATE mapping of the file (file).
func (h *Hypervisor) Restore(ctx context.Context, spec vmm.RestoreSpec) (vmm.Machine, error) {
	useUffd := h.cfg.Restore == RestoreUffd
	var handler *uffdHandler
	m, err := h.start(ctx, spec.ID, spec.MemMiB, func(dir string) error {
		if err := h.stage(dir, h.cfg.RootFS, "rootfs.ext4"); err != nil {
			return err
		}
		if err := h.stage(dir, spec.StatePath, "restore.state"); err != nil {
			return err
		}
		if !useUffd {
			return h.stage(dir, spec.MemPath, "restore.mem")
		}
		// The VMM never opens the memory file in this mode; it only
		// gets pages, through the socket it finds in its directory.
		sock := filepath.Join(dir, "uffd.sock")
		uh, err := startUffd(sock, spec.MemPath, h.cfg.UffdChunkPages)
		if err != nil {
			return fmt.Errorf("uffd: %w", err)
		}
		handler = uh
		if h.cfg.Jailer != "" {
			_ = os.Chown(sock, h.cfg.JailUID, h.cfg.JailGID)
		}
		return nil
	})
	if err != nil {
		if handler != nil {
			handler.Close()
		}
		return nil, err
	}
	m.uffd = handler
	t := time.Now()
	backend := map[string]any{"backend_type": "File", "backend_path": "restore.mem"}
	if useUffd {
		backend = map[string]any{"backend_type": "Uffd", "backend_path": "uffd.sock"}
	}
	err = m.call(ctx, http.MethodPut, "/snapshot/load", map[string]any{
		"snapshot_path": "restore.state",
		"mem_backend":   backend,
		"resume_vm":     true,
	})
	if err == nil && handler != nil {
		err = handler.Err()
	}
	if err != nil {
		_ = m.Kill()
		return nil, err
	}
	// The mapping (ours or the VMM's) keeps the memory file's inode alive;
	// the names are no longer needed. Dropping them here means a deleted
	// snapshot frees its disk space as soon as the last VM restored from
	// it exits.
	for _, name := range []string{"restore.state", "restore.mem", "uffd.sock"} {
		_ = os.Remove(filepath.Join(m.dir, name))
	}
	m.phase("load_snapshot", t)
	return m, nil
}

func (m *Machine) Pause(ctx context.Context) error {
	return m.call(ctx, http.MethodPatch, "/vm", map[string]string{"state": "Paused"})
}

func (m *Machine) Resume(ctx context.Context) error {
	return m.call(ctx, http.MethodPatch, "/vm", map[string]string{"state": "Resumed"})
}

// Snapshot writes a full snapshot. Without the jailer the VMM writes straight
// to the destination. A jailed VMM can only see its chroot, so it writes there
// and the files are then moved out (same filesystem, so the move is a rename).
func (m *Machine) Snapshot(ctx context.Context, statePath, memPath string) error {
	vmState, vmMem := statePath, memPath
	jailed := m.h.cfg.Jailer != ""
	if jailed {
		vmState, vmMem = "snap.state", "snap.mem"
		defer os.Remove(filepath.Join(m.dir, vmState))
		defer os.Remove(filepath.Join(m.dir, vmMem))
	}
	err := m.call(ctx, http.MethodPut, "/snapshot/create", map[string]any{
		"snapshot_type": "Full",
		"snapshot_path": vmState,
		"mem_file_path": vmMem,
	})
	if err != nil {
		return err
	}
	for _, mv := range [][2]string{{vmState, statePath}, {vmMem, memPath}} {
		if jailed {
			if err := os.Rename(filepath.Join(m.dir, mv[0]), mv[1]); err != nil {
				return fmt.Errorf("move snapshot out of the jail: %w", err)
			}
		}
		// Restores may run as an unprivileged jail user and only read.
		_ = os.Chmod(mv[1], 0o444)
	}
	return nil
}

// Dial connects to the guest agent through Firecracker's vsock proxy: connect
// to the unix socket, ask for the guest port, expect "OK <host port>".
func (m *Machine) Dial(ctx context.Context) (net.Conn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", filepath.Join(m.dir, vsockName))
	if err != nil {
		return nil, err
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(dl)
	} else {
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	}
	if _, err := fmt.Fprintf(c, "CONNECT %d\n", proto.AgentPort); err != nil {
		c.Close()
		return nil, err
	}
	// Read the reply one byte at a time: anything after the newline already
	// belongs to the agent protocol.
	line, err := readLine(c, 64)
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("vsock handshake: %w", err)
	}
	if !strings.HasPrefix(line, "OK ") {
		c.Close()
		return nil, fmt.Errorf("vsock handshake: unexpected reply %q", line)
	}
	_ = c.SetDeadline(time.Time{})
	return c, nil
}

func readLine(r io.Reader, max int) (string, error) {
	var b [1]byte
	var out []byte
	for len(out) < max {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return "", err
		}
		if b[0] == '\n' {
			return string(out), nil
		}
		out = append(out, b[0])
	}
	return "", errors.New("line too long")
}

// Kill stops the VMM and removes its directory. Idempotent.
func (m *Machine) Kill() error {
	m.killOnce.Do(func() {
		if pid := m.vmmPID(); pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		if m.cmd.Process != nil {
			_ = syscall.Kill(-m.cmd.Process.Pid, syscall.SIGKILL)
			<-m.done
		}
		if m.http != nil {
			m.http.CloseIdleConnections()
		}
		if m.uffd != nil {
			m.uffd.Close()
		}
		m.h.removeDir(m.id)
	})
	return nil
}

// Stats reads the VMM's memory accounting from /proc/<pid>/smaps_rollup.
func (m *Machine) Stats() (vmm.Stats, error) {
	st := vmm.Stats{PID: m.vmmPID()}
	f, err := os.Open(fmt.Sprintf("/proc/%d/smaps_rollup", st.PID))
	if err != nil {
		return st, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		v, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "Rss:":
			st.RssKB = v
		case "Pss:":
			st.PssKB = v
		case "Private_Dirty:":
			st.PrivateDirtyKB = v
		case "Private_Clean:":
			st.PrivateCleanKB = v
		case "Shared_Clean:":
			st.SharedCleanKB = v
		}
	}
	if m.uffd != nil {
		st.UffdFaults = m.uffd.faults.Load()
		st.UffdCopiedKB = m.uffd.copied.Load() / 1024
	}
	return st, sc.Err()
}

// cappedWriter forwards at most remaining bytes and silently drops the rest.
type cappedWriter struct {
	mu        sync.Mutex
	w         io.Writer
	remaining int64
}

func (c *cappedWriter) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(p)
	if int64(n) > c.remaining {
		p = p[:c.remaining]
	}
	c.remaining -= int64(len(p))
	if len(p) > 0 {
		_, _ = c.w.Write(p)
	}
	return n, nil
}

// DefaultConfig returns the layout produced by scripts/fetch-assets.sh and
// scripts/build-rootfs.sh under home.
func DefaultConfig(home string) Config {
	return Config{
		Binary: filepath.Join(home, "bin", "firecracker"),
		Kernel: filepath.Join(home, "vmlinux"),
		RootFS: filepath.Join(home, "rootfs.ext4"),
		RunDir: filepath.Join(home, "run"),
	}
}
