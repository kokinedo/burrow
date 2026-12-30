//go:build linux

package firecracker

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// uffdHandler serves a restored guest's page faults from the snapshot's memory
// file using userfaultfd.
//
// Firecracker's default restore maps the memory file MAP_PRIVATE. That is lazy
// and shares the page cache between VMs, but it has a pathological case: a
// guest page that is read first is mapped read-only from the page cache, and
// the first write to it afterwards must tear that mapping down and copy the
// page. Under nested virtualization that second fault costs roughly ten times
// more than faulting a private page in directly, and "read then write" is what
// a Python heap does on every object access (the reference count lives on the
// same page as the data).
//
// With the Uffd backend Firecracker registers guest memory with a userfaultfd
// and hands the descriptor to this process. Every missing page is resolved
// with UFFDIO_COPY, which installs a private, writable page in one step, so
// the expensive second fault never happens. Faults are served in chunks to cut
// the number of round trips.
type uffdHandler struct {
	ln    *net.UnixListener
	mem   []byte
	chunk uint64 // bytes copied per fault, a multiple of the page size

	mu     sync.Mutex
	uffd   int
	wakeR  int
	wakeW  int
	closed bool
	done   chan struct{}

	faults atomic.Int64
	copied atomic.Int64
	err    atomic.Value
}

type uffdMapping struct {
	Base   uint64 `json:"base_host_virt_addr"`
	Size   uint64 `json:"size"`
	Offset uint64 `json:"offset"`
}

const (
	uffdEventPagefault = 0x12
	uffdioCopy         = 0xc028aa03 // _IOWR(0xAA, 0x03, struct uffdio_copy)
	uffdioWake         = 0x8010aa02 // _IOR(0xAA, 0x02, struct uffdio_range)
	pageSize           = 4096
)

type uffdioCopyArg struct {
	Dst, Src, Len, Mode uint64
	Copy                int64
}

type uffdioRange struct{ Start, Len uint64 }

// startUffd listens on sockPath for Firecracker's handshake and then serves
// faults from memPath until the VMM goes away or Close is called.
func startUffd(sockPath, memPath string, chunkPages int) (*uffdHandler, error) {
	f, err := os.Open(memPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	mem, err := unix.Mmap(int(f.Fd()), 0, int(fi.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap memory file: %w", err)
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sockPath, Net: "unix"})
	if err != nil {
		_ = unix.Munmap(mem)
		return nil, err
	}
	var p [2]int
	if err := unix.Pipe2(p[:], unix.O_CLOEXEC|unix.O_NONBLOCK); err != nil {
		ln.Close()
		_ = unix.Munmap(mem)
		return nil, err
	}
	if chunkPages < 1 {
		chunkPages = 1
	}
	h := &uffdHandler{ln: ln, mem: mem, chunk: uint64(chunkPages) * pageSize, uffd: -1, wakeR: p[0], wakeW: p[1], done: make(chan struct{})}
	go h.run()
	return h, nil
}

func (h *uffdHandler) run() {
	defer close(h.done)
	defer func() {
		h.mu.Lock()
		if h.uffd >= 0 {
			unix.Close(h.uffd)
			h.uffd = -1
		}
		unix.Close(h.wakeR)
		_ = unix.Munmap(h.mem)
		h.mem = nil
		h.mu.Unlock()
	}()
	_ = h.ln.SetDeadline(time.Now().Add(15 * time.Second))
	conn, err := h.ln.AcceptUnix()
	h.ln.Close()
	if err != nil {
		h.fail(fmt.Errorf("uffd: VMM never connected: %w", err))
		return
	}
	// One message: a JSON description of the guest memory regions in the
	// VMM's address space, with the userfaultfd as SCM_RIGHTS.
	buf, oob := make([]byte, 16<<10), make([]byte, unix.CmsgSpace(4*4))
	n, oobn, _, _, err := conn.ReadMsgUnix(buf, oob)
	conn.Close()
	if err != nil {
		h.fail(fmt.Errorf("uffd: handshake: %w", err))
		return
	}
	var maps []uffdMapping
	if err := json.Unmarshal(buf[:n], &maps); err != nil {
		h.fail(fmt.Errorf("uffd: handshake body: %w", err))
		return
	}
	cmsgs, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil || len(cmsgs) == 0 {
		h.fail(errors.New("uffd: handshake carried no descriptor"))
		return
	}
	fds, err := unix.ParseUnixRights(&cmsgs[0])
	if err != nil || len(fds) == 0 {
		h.fail(errors.New("uffd: handshake carried no descriptor"))
		return
	}
	for _, extra := range fds[1:] {
		unix.Close(extra)
	}
	for _, m := range maps {
		if m.Offset+m.Size > uint64(len(h.mem)) {
			unix.Close(fds[0])
			h.fail(fmt.Errorf("uffd: region [%d,+%d) is outside the %d-byte memory file", m.Offset, m.Size, len(h.mem)))
			return
		}
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		unix.Close(fds[0])
		return
	}
	h.uffd = fds[0]
	uffd := h.uffd
	h.mu.Unlock()
	_ = unix.SetNonblock(uffd, true)

	pfds := []unix.PollFd{{Fd: int32(uffd), Events: unix.POLLIN}, {Fd: int32(h.wakeR), Events: unix.POLLIN}}
	var msg [32]byte
	for {
		if _, err := unix.Poll(pfds, -1); err != nil {
			if err == unix.EINTR {
				continue
			}
			h.fail(fmt.Errorf("uffd: poll: %w", err))
			return
		}
		if pfds[1].Revents != 0 || pfds[0].Revents&(unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0 {
			return // closed by us, or the VMM's address space is gone
		}
		for {
			n, err := unix.Read(uffd, msg[:])
			if err == unix.EINTR {
				continue
			}
			if err != nil || n != len(msg) {
				break // EAGAIN: queue drained
			}
			if msg[0] != uffdEventPagefault {
				continue
			}
			h.serve(uffd, maps, binary.LittleEndian.Uint64(msg[16:24]))
		}
	}
}

// serve resolves one fault by copying the chunk that contains addr.
func (h *uffdHandler) serve(uffd int, maps []uffdMapping, addr uint64) {
	for _, m := range maps {
		if addr < m.Base || addr >= m.Base+m.Size {
			continue
		}
		rel := (addr - m.Base) / h.chunk * h.chunk
		n := h.chunk
		if rel+n > m.Size {
			n = m.Size - rel
		}
		h.faults.Add(1)
		arg := uffdioCopyArg{Dst: m.Base + rel, Src: uint64(uintptr(unsafe.Pointer(&h.mem[m.Offset+rel]))), Len: n}
		for {
			_, _, e := unix.Syscall(unix.SYS_IOCTL, uintptr(uffd), uffdioCopy, uintptr(unsafe.Pointer(&arg)))
			if e == 0 {
				h.copied.Add(int64(n))
				return
			}
			if e == unix.EAGAIN && arg.Copy >= 0 {
				// Partial progress or a concurrent mm change: resume.
				done := uint64(arg.Copy)
				arg.Dst, arg.Src, arg.Len, arg.Copy = arg.Dst+done, arg.Src+done, arg.Len-done, 0
				h.copied.Add(int64(done))
				if arg.Len == 0 {
					return
				}
				continue
			}
			if e == unix.EEXIST {
				// Already populated (a duplicate fault). Chunks are
				// copied whole, so just make sure nobody is left asleep.
				r := uffdioRange{Start: m.Base + rel, Len: n}
				_, _, _ = unix.Syscall(unix.SYS_IOCTL, uintptr(uffd), uffdioWake, uintptr(unsafe.Pointer(&r)))
				return
			}
			if e != unix.ESRCH && e != unix.ENOENT { // the VMM is exiting
				h.fail(fmt.Errorf("uffd: UFFDIO_COPY at %#x: %w", arg.Dst, e))
			}
			return
		}
	}
}

func (h *uffdHandler) fail(err error) { h.err.CompareAndSwap(nil, err) }

// Err reports the first error the handler hit, if any.
func (h *uffdHandler) Err() error {
	if e, ok := h.err.Load().(error); ok {
		return e
	}
	return nil
}

// Close stops the handler and waits for it to release the mapping.
func (h *uffdHandler) Close() {
	h.mu.Lock()
	if !h.closed {
		h.closed = true
		h.ln.Close()
		_, _ = unix.Write(h.wakeW, []byte{1})
	}
	h.mu.Unlock()
	<-h.done
	h.mu.Lock()
	if h.wakeW >= 0 {
		unix.Close(h.wakeW)
		h.wakeW = -1
	}
	h.mu.Unlock()
}
