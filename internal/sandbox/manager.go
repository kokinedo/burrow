// Package sandbox is the control plane: it owns the set of microVMs, enforces
// limits on them, and guarantees that every one of them is eventually cleaned
// up, whatever the guest or the caller does.
package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/vmm"
)

// Errors returned by the manager.
var (
	ErrNotFound = errors.New("not found")
	ErrCapacity = errors.New("capacity exceeded")
	ErrClosed   = errors.New("manager is closed")
	ErrNotReady = errors.New("sandbox is not ready")
	ErrInvalid  = errors.New("invalid request")
)

// Config configures a Manager. Zero values get conservative defaults.
type Config struct {
	Hypervisor  vmm.Hypervisor
	SnapshotDir string

	// Host-wide ceilings.
	MaxSandboxes int // concurrent microVMs, including ones still starting
	MaxTotalMiB  int // sum of guest memory across all microVMs

	// Per-sandbox ceilings and defaults.
	DefaultVCPUs  int
	DefaultMemMiB int
	MaxVCPUs      int
	MaxMemMiB     int

	// Per-exec limits.
	DefaultTimeout time.Duration
	MaxTimeout     time.Duration
	MaxOutput      int64 // bytes of stdout+stderr per exec
	PidsMax        int   // tasks per exec, enforced by a guest cgroup

	// Lifetime is how long a sandbox may exist before it is destroyed.
	Lifetime time.Duration
	// ReadyTimeout bounds boot/restore until the agent answers.
	ReadyTimeout time.Duration
	// KillGrace is how long past an exec's deadline the host waits for the
	// guest agent to report before it stops trusting the guest and kills
	// the whole microVM.
	KillGrace time.Duration

	Logger *slog.Logger
}

func (c *Config) defaults() {
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&c.MaxSandboxes, 64)
	def(&c.DefaultVCPUs, 1)
	def(&c.DefaultMemMiB, 256)
	def(&c.MaxVCPUs, 4)
	def(&c.MaxMemMiB, 2048)
	def(&c.MaxTotalMiB, c.MaxSandboxes*c.DefaultMemMiB)
	def(&c.PidsMax, 256)
	dur := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	dur(&c.DefaultTimeout, 30*time.Second)
	dur(&c.MaxTimeout, 5*time.Minute)
	dur(&c.Lifetime, 30*time.Minute)
	dur(&c.ReadyTimeout, 20*time.Second)
	dur(&c.KillGrace, 3*time.Second)
	if c.MaxOutput <= 0 {
		c.MaxOutput = 1 << 20
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
}

// State is a sandbox lifecycle state.
type State string

const (
	StateStarting  State = "starting"
	StateReady     State = "ready"
	StateDestroyed State = "destroyed"
)

// Info is the public view of a sandbox.
type Info struct {
	ID       string      `json:"id"`
	State    State       `json:"state"`
	Parent   string      `json:"parent,omitempty"`
	Snapshot string      `json:"snapshot,omitempty"`
	Cold     bool        `json:"cold_boot"`
	VCPUs    int         `json:"vcpus"`
	MemMiB   int         `json:"mem_mib"`
	Created  time.Time   `json:"created"`
	Expires  time.Time   `json:"expires"`
	ReadyMs  float64     `json:"ready_ms"`
	Phases   []vmm.Phase `json:"phases,omitempty"`
	Session  bool        `json:"session"`
}

// SnapshotInfo is the public view of a snapshot.
type SnapshotInfo struct {
	ID       string    `json:"id"`
	Source   string    `json:"source"`
	VCPUs    int       `json:"vcpus"`
	MemMiB   int       `json:"mem_mib"`
	Bytes    int64     `json:"bytes"`
	Created  time.Time `json:"created"`
	Session  bool      `json:"session"`
	Template bool      `json:"template,omitempty"`
	PauseMs  float64   `json:"pause_ms"`
	WriteMs  float64   `json:"write_ms"`
	ResumeMs float64   `json:"resume_ms"`
}

type sandbox struct {
	info Info
	m    vmm.Machine
	// op serialises snapshots against in-flight guest operations: execs
	// hold it shared, a snapshot holds it exclusively.
	op  sync.RWMutex
	ttl *time.Timer
}

type snapshot struct {
	info      SnapshotInfo
	statePath string
	memPath   string
}

// Manager owns sandboxes and snapshots.
type Manager struct {
	cfg Config
	log *slog.Logger

	mu        sync.Mutex
	closed    bool
	sandboxes map[string]*sandbox
	snapshots map[string]*snapshot
	template  string
	created   int64
	destroyed int64
	vmKills   int64
	wg        sync.WaitGroup
}

// New returns a Manager.
func New(cfg Config) (*Manager, error) {
	if cfg.Hypervisor == nil {
		return nil, errors.New("sandbox: Hypervisor is required")
	}
	if cfg.SnapshotDir == "" {
		return nil, errors.New("sandbox: SnapshotDir is required")
	}
	cfg.defaults()
	if err := os.MkdirAll(cfg.SnapshotDir, 0o755); err != nil {
		return nil, err
	}
	// Snapshot files from a previous run reference nothing we can restore
	// with confidence; start clean.
	stale, _ := filepath.Glob(filepath.Join(cfg.SnapshotDir, "snap-*"))
	for _, p := range stale {
		_ = os.Remove(p)
	}
	return &Manager{
		cfg:       cfg,
		log:       cfg.Logger,
		sandboxes: map[string]*sandbox{},
		snapshots: map[string]*snapshot{},
	}, nil
}

func newID(prefix string) string {
	var b [5]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

func msSince(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }

// CreateOptions selects how a sandbox starts.
type CreateOptions struct {
	// Snapshot restores from this snapshot. Empty uses the template
	// snapshot if one exists (see Warm), otherwise a cold boot.
	Snapshot string
	// Cold forces a boot from kernel and root filesystem.
	Cold   bool
	VCPUs  int
	MemMiB int
	parent string
}

// Create starts a sandbox and returns once its agent answers.
func (m *Manager) Create(ctx context.Context, opts CreateOptions) (Info, error) {
	m.mu.Lock()
	snapID := opts.Snapshot
	if snapID == "" && !opts.Cold && m.template != "" {
		// A caller asking for a specific size cannot use the template.
		t := m.snapshots[m.template]
		if (opts.VCPUs == 0 || opts.VCPUs == t.info.VCPUs) && (opts.MemMiB == 0 || opts.MemMiB == t.info.MemMiB) {
			snapID = m.template
		}
	}
	var snap *snapshot
	if snapID != "" {
		if opts.Cold {
			m.mu.Unlock()
			return Info{}, fmt.Errorf("%w: cold and snapshot are mutually exclusive", ErrInvalid)
		}
		snap = m.snapshots[snapID]
		if snap == nil {
			m.mu.Unlock()
			return Info{}, fmt.Errorf("snapshot %s: %w", snapID, ErrNotFound)
		}
	}
	vcpus, mem := opts.VCPUs, opts.MemMiB
	if snap != nil {
		vcpus, mem = snap.info.VCPUs, snap.info.MemMiB
	}
	if vcpus == 0 {
		vcpus = m.cfg.DefaultVCPUs
	}
	if mem == 0 {
		mem = m.cfg.DefaultMemMiB
	}
	if vcpus < 1 || vcpus > m.cfg.MaxVCPUs || mem < 64 || mem > m.cfg.MaxMemMiB {
		m.mu.Unlock()
		return Info{}, fmt.Errorf("%w: vcpus must be 1..%d and mem_mib 64..%d", ErrInvalid, m.cfg.MaxVCPUs, m.cfg.MaxMemMiB)
	}
	// Admission control happens under the lock and counts sandboxes that
	// are still starting, so concurrent creates cannot overshoot.
	if m.closed {
		m.mu.Unlock()
		return Info{}, ErrClosed
	}
	total := 0
	for _, sb := range m.sandboxes {
		total += sb.info.MemMiB
	}
	if n := len(m.sandboxes); n >= m.cfg.MaxSandboxes {
		m.mu.Unlock()
		return Info{}, fmt.Errorf("%w: %d sandboxes running", ErrCapacity, n)
	}
	if total+mem > m.cfg.MaxTotalMiB {
		m.mu.Unlock()
		return Info{}, fmt.Errorf("%w: %d MiB of %d MiB guest memory in use", ErrCapacity, total, m.cfg.MaxTotalMiB)
	}
	now := time.Now()
	sb := &sandbox{info: Info{
		ID: newID("sb-"), State: StateStarting, Parent: opts.parent, Snapshot: snapID,
		Cold: snap == nil, VCPUs: vcpus, MemMiB: mem, Created: now, Expires: now.Add(m.cfg.Lifetime),
	}}
	if snap != nil {
		sb.info.Session = snap.info.Session
		if sb.info.Parent == "" && !snap.info.Template {
			sb.info.Parent = snap.info.Source
		}
	}
	m.sandboxes[sb.info.ID] = sb
	m.created++
	m.wg.Add(1)
	var statePath, memPath string
	if snap != nil {
		statePath, memPath = snap.statePath, snap.memPath
	}
	m.mu.Unlock()
	defer m.wg.Done()

	start := time.Now()
	sctx, cancel := context.WithTimeout(ctx, m.cfg.ReadyTimeout)
	defer cancel()
	var machine vmm.Machine
	var phases []vmm.Phase
	var err error
	if snap != nil {
		machine, err = m.cfg.Hypervisor.Restore(sctx, vmm.RestoreSpec{ID: sb.info.ID, StatePath: statePath, MemPath: memPath, MemMiB: mem})
	} else {
		machine, err = m.cfg.Hypervisor.Boot(sctx, vmm.BootSpec{ID: sb.info.ID, VCPUs: vcpus, MemMiB: mem})
	}
	if err == nil {
		t := time.Now()
		if err = waitReady(sctx, machine); err == nil && snap != nil {
			err = thaw(sctx, machine, sb.info.ID)
		}
		if err == nil {
			d := time.Since(t)
			phases = append(append([]vmm.Phase(nil), machine.Timings()...),
				vmm.Phase{Name: "agent_ready", Duration: d, Ms: float64(d.Microseconds()) / 1000})
		}
	}
	if err != nil {
		if machine != nil {
			_ = machine.Kill()
		}
		m.mu.Lock()
		if m.sandboxes[sb.info.ID] == sb {
			delete(m.sandboxes, sb.info.ID)
			m.destroyed++
		}
		m.mu.Unlock()
		return Info{}, fmt.Errorf("start sandbox: %w", err)
	}

	m.mu.Lock()
	if sb.info.State == StateDestroyed {
		// Destroyed (or the manager closed) while it was starting.
		m.mu.Unlock()
		_ = machine.Kill()
		return Info{}, fmt.Errorf("sandbox %s was destroyed while starting", sb.info.ID)
	}
	sb.m = machine
	sb.info.State = StateReady
	sb.info.ReadyMs = msSince(start)
	sb.info.Phases = phases
	id := sb.info.ID
	sb.ttl = time.AfterFunc(time.Until(sb.info.Expires), func() {
		m.log.Info("sandbox lifetime expired", "id", id)
		_ = m.Destroy(id)
	})
	info := sb.info
	m.mu.Unlock()

	// If the VMM exits on its own (guest shut down, crashed, OOM-killed on
	// the host), reap the sandbox instead of leaving a dead entry behind.
	go func() {
		<-machine.Done()
		if m.Destroy(id) == nil {
			m.log.Warn("microVM exited on its own; sandbox reaped", "id", id)
		}
	}()
	return info, nil
}

// waitReady polls the agent port until it answers a ping.
func waitReady(ctx context.Context, machine vmm.Machine) error {
	delay := 500 * time.Microsecond
	var last error
	for {
		if err := ping(ctx, machine); err == nil {
			return nil
		} else {
			last = err
		}
		select {
		case <-machine.Done():
			return fmt.Errorf("microVM exited before the agent was ready (last error: %v)", last)
		case <-ctx.Done():
			return fmt.Errorf("agent not ready: %w (last error: %v)", ctx.Err(), last)
		case <-time.After(delay):
		}
		if delay < 5*time.Millisecond {
			delay *= 2
		}
	}
}

func ping(ctx context.Context, machine vmm.Machine) error {
	_, err := roundTrip(ctx, machine, &proto.Request{Op: proto.OpPing}, time.Second)
	return err
}

func thaw(ctx context.Context, machine vmm.Machine, hostname string) error {
	seed := make([]byte, 64)
	_, _ = rand.Read(seed)
	_, err := roundTrip(ctx, machine, &proto.Request{Op: proto.OpThaw, Thaw: &proto.ThawRequest{
		UnixNanos: time.Now().UnixNano(), Entropy: seed, Hostname: hostname,
	}}, 2*time.Second)
	return err
}

// roundTrip performs a request that has a single reply frame.
func roundTrip(ctx context.Context, machine vmm.Machine, req *proto.Request, timeout time.Duration) ([]byte, error) {
	c, err := machine.Dial(ctx)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(timeout))
	if err := proto.WriteJSON(c, proto.FrameRequest, req); err != nil {
		return nil, err
	}
	t, p, err := proto.ReadFrame(c)
	if err != nil {
		return nil, err
	}
	switch t {
	case proto.FrameReply:
		return p, nil
	case proto.FrameError:
		return nil, &proto.Error{Msg: string(p)}
	}
	return nil, fmt.Errorf("unexpected frame %q", byte(t))
}

// get returns a ready sandbox.
func (m *Manager) get(id string) (*sandbox, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb := m.sandboxes[id]
	if sb == nil {
		return nil, fmt.Errorf("sandbox %s: %w", id, ErrNotFound)
	}
	if sb.info.State != StateReady {
		return nil, fmt.Errorf("sandbox %s: %w", id, ErrNotReady)
	}
	return sb, nil
}

// Get returns one sandbox.
func (m *Manager) Get(id string) (Info, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb := m.sandboxes[id]
	if sb == nil {
		return Info{}, fmt.Errorf("sandbox %s: %w", id, ErrNotFound)
	}
	return sb.info, nil
}

// List returns all sandboxes, oldest first.
func (m *Manager) List() []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Info, 0, len(m.sandboxes))
	for _, sb := range m.sandboxes {
		out = append(out, sb.info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Created.Before(out[j].Created) })
	return out
}

// Destroy stops a sandbox and releases everything it holds. It is safe to call
// concurrently and repeatedly; only the first call for an ID returns nil.
func (m *Manager) Destroy(id string) error {
	m.mu.Lock()
	sb := m.sandboxes[id]
	if sb == nil {
		m.mu.Unlock()
		return fmt.Errorf("sandbox %s: %w", id, ErrNotFound)
	}
	delete(m.sandboxes, id)
	sb.info.State = StateDestroyed
	m.destroyed++
	machine, ttl := sb.m, sb.ttl
	m.mu.Unlock()
	if ttl != nil {
		ttl.Stop()
	}
	if machine != nil {
		// Killing the VMM also severs every agent connection, so any
		// exec still in flight returns promptly.
		return machine.Kill()
	}
	return nil
}

// Stats summarises the manager.
type Stats struct {
	Sandboxes    int    `json:"sandboxes"`
	Snapshots    int    `json:"snapshots"`
	GuestMemMiB  int    `json:"guest_mem_mib"`
	MaxSandboxes int    `json:"max_sandboxes"`
	MaxTotalMiB  int    `json:"max_total_mib"`
	Created      int64  `json:"created_total"`
	Destroyed    int64  `json:"destroyed_total"`
	VMKills      int64  `json:"vm_kills_total"`
	Template     string `json:"template,omitempty"`
}

// Stats returns current counters.
func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Stats{
		Sandboxes: len(m.sandboxes), Snapshots: len(m.snapshots),
		MaxSandboxes: m.cfg.MaxSandboxes, MaxTotalMiB: m.cfg.MaxTotalMiB,
		Created: m.created, Destroyed: m.destroyed, VMKills: m.vmKills, Template: m.template,
	}
	for _, sb := range m.sandboxes {
		st.GuestMemMiB += sb.info.MemMiB
	}
	return st
}

// MachineStats returns host memory accounting for a sandbox's VMM process.
func (m *Manager) MachineStats(id string) (vmm.Stats, error) {
	sb, err := m.get(id)
	if err != nil {
		return vmm.Stats{}, err
	}
	return sb.m.Stats()
}

// Close destroys every sandbox and snapshot. The manager cannot be reused.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	ids := make([]string, 0, len(m.sandboxes))
	for id := range m.sandboxes {
		ids = append(ids, id)
	}
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() { defer wg.Done(); _ = m.Destroy(id) }()
	}
	wg.Wait()
	// Creates that were mid-start saw StateDestroyed and are killing their
	// machines; wait for them so Close really means "nothing is left".
	m.wg.Wait()
	m.mu.Lock()
	snaps := m.snapshots
	m.snapshots = map[string]*snapshot{}
	m.template = ""
	m.mu.Unlock()
	for _, s := range snaps {
		_ = os.Remove(s.statePath)
		_ = os.Remove(s.memPath)
	}
}
