// Package fakevmm is an in-process hypervisor for tests. It speaks the real
// agent protocol over net.Pipe and models just enough machine behaviour
// (files, snapshot, restore, pause, death) to exercise the manager.
package fakevmm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/vmm"
)

// Hypervisor is a fake vmm.Hypervisor.
type Hypervisor struct {
	mu       sync.Mutex
	machines map[string]*Machine
	// BootErr and RestoreErr, when set, make the next start fail.
	BootErr    error
	RestoreErr error
	// BootDelay simulates a slow start.
	BootDelay time.Duration
	// NeverReady makes machines start but never answer the agent port.
	NeverReady bool
	Boots      int
	Restores   int
}

// New returns an empty fake hypervisor.
func New() *Hypervisor { return &Hypervisor{machines: map[string]*Machine{}} }

// Live returns the number of machines that have not been killed.
func (h *Hypervisor) Live() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.machines)
}

// Get returns a live machine by ID.
func (h *Hypervisor) Get(id string) *Machine {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.machines[id]
}

type image struct {
	Files  map[string][]byte `json:"files"`
	VCPUs  int               `json:"vcpus"`
	MemMiB int               `json:"mem_mib"`
	Thawed int               `json:"-"`
}

// Boot implements vmm.Hypervisor.
func (h *Hypervisor) Boot(ctx context.Context, spec vmm.BootSpec) (vmm.Machine, error) {
	h.mu.Lock()
	err := h.BootErr
	h.BootErr = nil
	h.Boots++
	delay := h.BootDelay
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return h.add(spec.ID, image{Files: map[string][]byte{}, VCPUs: spec.VCPUs, MemMiB: spec.MemMiB}), nil
}

// Restore implements vmm.Hypervisor.
func (h *Hypervisor) Restore(ctx context.Context, spec vmm.RestoreSpec) (vmm.Machine, error) {
	h.mu.Lock()
	err := h.RestoreErr
	h.RestoreErr = nil
	h.Restores++
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(spec.StatePath)
	if err != nil {
		return nil, fmt.Errorf("fake restore: %w", err)
	}
	if _, err := os.Stat(spec.MemPath); err != nil {
		return nil, fmt.Errorf("fake restore: %w", err)
	}
	var img image
	if err := json.Unmarshal(b, &img); err != nil {
		return nil, err
	}
	if img.Files == nil {
		img.Files = map[string][]byte{}
	}
	return h.add(spec.ID, img), nil
}

func (h *Hypervisor) add(id string, img image) *Machine {
	m := &Machine{h: h, id: id, img: img, done: make(chan struct{}), neverReady: h.NeverReady}
	h.mu.Lock()
	h.machines[id] = m
	h.mu.Unlock()
	return m
}

// Machine is a fake vmm.Machine.
type Machine struct {
	h    *Hypervisor
	id   string
	done chan struct{}

	mu         sync.Mutex
	img        image
	paused     bool
	dead       bool
	neverReady bool
	conns      []net.Conn
	// Thaws counts thaw requests received.
	Thaws int
	// Kills counts Kill calls, to check idempotency.
	Kills int
}

func (m *Machine) ID() string            { return m.id }
func (m *Machine) Done() <-chan struct{} { return m.done }
func (m *Machine) Timings() []vmm.Phase  { return nil }
func (m *Machine) Stats() (vmm.Stats, error) {
	return vmm.Stats{PID: 1, RssKB: int64(m.img.MemMiB) * 1024}, nil
}

// Crash simulates the VMM process dying on its own.
func (m *Machine) Crash() { _ = m.Kill() }

func (m *Machine) Pause(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dead {
		return errors.New("machine is dead")
	}
	m.paused = true
	return nil
}

func (m *Machine) Resume(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dead {
		return errors.New("machine is dead")
	}
	m.paused = false
	return nil
}

func (m *Machine) Snapshot(_ context.Context, statePath, memPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dead {
		return errors.New("machine is dead")
	}
	if !m.paused {
		return errors.New("snapshot requires a paused machine")
	}
	b, err := json.Marshal(m.img)
	if err != nil {
		return err
	}
	if err := os.WriteFile(statePath, b, 0o600); err != nil {
		return err
	}
	return os.WriteFile(memPath, []byte("fake guest memory"), 0o600)
}

func (m *Machine) Kill() error {
	m.mu.Lock()
	m.Kills++
	if m.dead {
		m.mu.Unlock()
		return nil
	}
	m.dead = true
	conns := m.conns
	m.conns = nil
	m.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	m.h.mu.Lock()
	delete(m.h.machines, m.id)
	m.h.mu.Unlock()
	close(m.done)
	return nil
}

func (m *Machine) Dial(context.Context) (net.Conn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dead {
		return nil, errors.New("machine is dead")
	}
	if m.neverReady {
		return nil, errors.New("connection refused")
	}
	host, guest := net.Pipe()
	m.conns = append(m.conns, host, guest)
	go m.serve(guest)
	return host, nil
}

// serve is a tiny scripted guest agent. argv[0] selects the behaviour:
//
//	echo <text...>   write text to stdout, exit 0
//	fail <code>      exit with code
//	sleep <ms>       sleep, honouring the request timeout like the real agent
//	hang             never answer (an unresponsive guest)
//	spew <bytes>     ignore the output cap and write this many bytes
//	cat <path>       print a file written earlier with write_file
func (m *Machine) serve(c net.Conn) {
	defer c.Close()
	t, payload, err := proto.ReadFrame(c)
	if err != nil || t != proto.FrameRequest {
		return
	}
	var req proto.Request
	if json.Unmarshal(payload, &req) != nil {
		return
	}
	switch req.Op {
	case proto.OpPing:
		_ = proto.WriteJSON(c, proto.FrameReply, proto.PingReply{Kernel: "fake", BootID: m.id})
	case proto.OpThaw:
		m.mu.Lock()
		m.Thaws++
		m.mu.Unlock()
		_ = proto.WriteJSON(c, proto.FrameReply, struct{}{})
	case proto.OpSessionStart, proto.OpSessionStop:
		_ = proto.WriteJSON(c, proto.FrameReply, struct{}{})
	case proto.OpSessionRun:
		_ = proto.WriteFrame(c, proto.FrameStdout, []byte("ran: "+req.Session.Code))
		_ = proto.WriteJSON(c, proto.FrameExit, proto.ExitStatus{})
	case proto.OpWriteFile:
		var data []byte
		for {
			t, p, err := proto.ReadFrame(c)
			if err != nil {
				return
			}
			if t == proto.FrameEnd {
				break
			}
			data = append(data, p...)
		}
		m.mu.Lock()
		m.img.Files[req.File.Path] = data
		m.mu.Unlock()
		_ = proto.WriteJSON(c, proto.FrameReply, map[string]int{"size": len(data)})
	case proto.OpReadFile:
		m.mu.Lock()
		data, ok := m.img.Files[req.File.Path]
		m.mu.Unlock()
		if !ok {
			_ = proto.WriteFrame(c, proto.FrameError, []byte("no such file"))
			return
		}
		_ = proto.WriteFrame(c, proto.FrameData, data)
		_ = proto.WriteJSON(c, proto.FrameReply, map[string]int{"size": len(data)})
	case proto.OpExec:
		m.exec(c, req.Exec)
	}
}

func (m *Machine) exec(c net.Conn, req *proto.ExecRequest) {
	arg := func(i int) string {
		if i < len(req.Argv) {
			return req.Argv[i]
		}
		return ""
	}
	exit := func(st proto.ExitStatus) { _ = proto.WriteJSON(c, proto.FrameExit, st) }
	switch req.Argv[0] {
	case "echo":
		_ = proto.WriteFrame(c, proto.FrameStdout, []byte(strings.Join(req.Argv[1:], " ")+"\n"))
		exit(proto.ExitStatus{})
	case "fail":
		code, _ := strconv.Atoi(arg(1))
		_ = proto.WriteFrame(c, proto.FrameStderr, []byte("boom\n"))
		exit(proto.ExitStatus{Code: code})
	case "sleep":
		n, _ := strconv.Atoi(arg(1))
		d := time.Duration(n) * time.Millisecond
		if req.TimeoutMs > 0 && d > time.Duration(req.TimeoutMs)*time.Millisecond {
			time.Sleep(time.Duration(req.TimeoutMs) * time.Millisecond)
			exit(proto.ExitStatus{Code: 137, Signal: "SIGKILL", TimedOut: true})
			return
		}
		time.Sleep(d)
		exit(proto.ExitStatus{})
	case "hang":
		var b [1]byte
		_, _ = c.Read(b[:]) // until the host gives up and closes
	case "spew":
		n, _ := strconv.Atoi(arg(1))
		chunk := make([]byte, 4096)
		for i := range chunk {
			chunk[i] = 'x'
		}
		for n > 0 {
			k := len(chunk)
			if n < k {
				k = n
			}
			if proto.WriteFrame(c, proto.FrameStdout, chunk[:k]) != nil {
				return
			}
			n -= k
		}
		exit(proto.ExitStatus{})
	case "cat":
		m.mu.Lock()
		data, ok := m.img.Files[arg(1)]
		m.mu.Unlock()
		if !ok {
			exit(proto.ExitStatus{Code: 1})
			return
		}
		_ = proto.WriteFrame(c, proto.FrameStdout, data)
		exit(proto.ExitStatus{})
	default:
		exit(proto.ExitStatus{Code: 127})
	}
}
