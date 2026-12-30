//go:build linux

package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/kokinedo/burrow/internal/proto"
)

const (
	sandboxUID = 1000
	sandboxGID = 1000
	cgroupRoot = "/sys/fs/cgroup/burrow"

	defaultMaxOutput = 1 << 20
	defaultPidsMax   = 256
)

// Server handles agent connections. It is independent of the transport so the
// same code is exercised over a unix socket in tests and over vsock in a VM.
type Server struct {
	// CgroupRoot is a delegated cgroup v2 directory. Empty disables cgroup
	// confinement (used by tests that run unprivileged); process groups are
	// used for cleanup instead.
	CgroupRoot string
	// Unprivileged skips the uid switch, for tests that do not run as root.
	Unprivileged bool

	mu       sync.Mutex
	seq      uint64
	sessions map[string]*session
}

// NewServer returns a Server.
func NewServer(cgroupRoot string) *Server {
	return &Server{CgroupRoot: cgroupRoot, sessions: map[string]*session{}}
}

func serveVsock(port uint32) error {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("vsock socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: port}); err != nil {
		return fmt.Errorf("vsock bind: %w", err)
	}
	if err := unix.Listen(fd, 128); err != nil {
		return fmt.Errorf("vsock listen: %w", err)
	}
	root := cgroupRoot
	if _, err := os.Stat(root + "/cgroup.procs"); err != nil {
		root = ""
	}
	srv := NewServer(root)
	for {
		nfd, _, err := unix.Accept4(fd, unix.SOCK_CLOEXEC)
		if err != nil {
			if err == unix.EINTR || err == unix.ECONNABORTED {
				continue
			}
			return fmt.Errorf("vsock accept: %w", err)
		}
		// Non-blocking so the Go poller owns the fd: Close then reliably
		// interrupts a blocked Read, which is how cancellation is detected.
		if err := unix.SetNonblock(nfd, true); err != nil {
			unix.Close(nfd)
			continue
		}
		go srv.Handle(os.NewFile(uintptr(nfd), "vsock"))
	}
}

// conn serialises frame writes from concurrent goroutines.
type conn struct {
	rw io.ReadWriteCloser
	mu sync.Mutex
}

func (c *conn) send(t proto.FrameType, p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(p) > proto.MaxFrame {
		if err := proto.WriteFrame(c.rw, t, p[:proto.MaxFrame]); err != nil {
			return err
		}
		p = p[proto.MaxFrame:]
	}
	return proto.WriteFrame(c.rw, t, p)
}

func (c *conn) sendJSON(t proto.FrameType, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.send(t, b)
}

func (c *conn) fail(err error) { _ = c.send(proto.FrameError, []byte(err.Error())) }

// Handle serves one connection, which carries one operation.
func (s *Server) Handle(rw io.ReadWriteCloser) {
	c := &conn{rw: rw}
	defer rw.Close()
	t, payload, err := proto.ReadFrame(rw)
	if err != nil {
		return
	}
	if t != proto.FrameRequest {
		c.fail(errors.New("expected request frame"))
		return
	}
	var req proto.Request
	if err := json.Unmarshal(payload, &req); err != nil {
		c.fail(fmt.Errorf("bad request: %w", err))
		return
	}
	switch req.Op {
	case proto.OpPing:
		s.mu.Lock()
		n := len(s.sessions)
		s.mu.Unlock()
		_ = c.sendJSON(proto.FrameReply, pingInfo(n))
	case proto.OpThaw:
		if req.Thaw == nil {
			c.fail(errors.New("thaw: missing body"))
			return
		}
		if err := thaw(req.Thaw); err != nil {
			c.fail(err)
			return
		}
		_ = c.sendJSON(proto.FrameReply, struct{}{})
	case proto.OpExec:
		if req.Exec == nil || len(req.Exec.Argv) == 0 {
			c.fail(errors.New("exec: empty argv"))
			return
		}
		s.exec(c, req.Exec)
	case proto.OpWriteFile:
		s.writeFile(c, req.File)
	case proto.OpReadFile:
		s.readFile(c, req.File)
	case proto.OpSessionStart:
		s.sessionStart(c, req.Session)
	case proto.OpSessionRun:
		s.sessionRun(c, req.Session)
	case proto.OpSessionStop:
		s.sessionStop(c, req.Session)
	default:
		c.fail(fmt.Errorf("unknown op %q", req.Op))
	}
}

func pingInfo(sessions int) proto.PingReply {
	var r proto.PingReply
	var u unix.Utsname
	if unix.Uname(&u) == nil {
		r.Kernel = unix.ByteSliceToString(u.Release[:])
	}
	if b, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		r.BootID = strings.TrimSpace(string(b))
	}
	var ts unix.Timespec
	if unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts) == nil {
		r.UptimeMs = float64(ts.Nano()) / 1e6
	}
	r.Sessions = sessions
	return r
}

// watchCancel returns a channel that is closed when the host hangs up.
func watchCancel(c *conn) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		var b [1]byte
		for {
			if _, err := c.rw.Read(b[:]); err != nil {
				return
			}
		}
	}()
	return ch
}

func (s *Server) writeFile(c *conn, req *proto.FileRequest) {
	if req == nil || !filepath.IsAbs(req.Path) {
		c.fail(errors.New("write_file: absolute path required"))
		return
	}
	path := filepath.Clean(req.Path)
	if err := mkdirAllOwned(filepath.Dir(path), s.Unprivileged); err != nil {
		c.fail(err)
		return
	}
	mode := os.FileMode(req.Mode & 0o777)
	if mode == 0 {
		mode = 0o644
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		c.fail(err)
		return
	}
	var n int64
	for {
		t, p, err := proto.ReadFrame(c.rw)
		if err != nil {
			f.Close()
			return
		}
		if t == proto.FrameEnd {
			break
		}
		if t != proto.FrameData {
			f.Close()
			c.fail(errors.New("write_file: unexpected frame"))
			return
		}
		m, err := f.Write(p)
		n += int64(m)
		if err != nil {
			f.Close()
			c.fail(err)
			return
		}
	}
	if err := f.Close(); err != nil {
		c.fail(err)
		return
	}
	if !s.Unprivileged {
		_ = os.Chown(path, sandboxUID, sandboxGID)
	}
	_ = c.sendJSON(proto.FrameReply, map[string]int64{"size": n})
}

func mkdirAllOwned(dir string, unprivileged bool) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	if err := mkdirAllOwned(filepath.Dir(dir), unprivileged); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !os.IsExist(err) {
		return err
	}
	if !unprivileged {
		_ = os.Chown(dir, sandboxUID, sandboxGID)
	}
	return nil
}

func (s *Server) readFile(c *conn, req *proto.FileRequest) {
	if req == nil || !filepath.IsAbs(req.Path) {
		c.fail(errors.New("read_file: absolute path required"))
		return
	}
	f, err := os.Open(filepath.Clean(req.Path))
	if err != nil {
		c.fail(err)
		return
	}
	defer f.Close()
	buf := make([]byte, 256<<10)
	var total int64
	for {
		n, err := f.Read(buf)
		if n > 0 {
			total += int64(n)
			if werr := c.send(proto.FrameData, buf[:n]); werr != nil {
				return
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			c.fail(err)
			return
		}
	}
	_ = c.sendJSON(proto.FrameReply, map[string]int64{"size": total})
}

func logf(format string, a ...any) { log.Printf(format, a...) }
