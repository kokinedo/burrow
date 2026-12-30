// Package proto defines the wire protocol spoken between the host control
// plane and the guest agent over a vsock stream.
//
// Every message is a frame: one type byte, a 4-byte big-endian payload length,
// then the payload. A connection carries exactly one operation: the host sends
// a FrameRequest (JSON), the agent answers with zero or more stream frames
// (stdout, stderr, data) and ends with exactly one terminal frame (FrameExit,
// FrameReply or FrameError). The host cancels an operation by closing the
// connection; the agent treats EOF as "kill whatever this connection started".
package proto

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// AgentPort is the vsock port the guest agent listens on.
const AgentPort = 1024

// MaxFrame bounds a single frame payload. Both sides reject larger frames so a
// hostile peer cannot make the other allocate unbounded memory.
const MaxFrame = 4 << 20

// FrameType tags a frame.
type FrameType byte

const (
	FrameRequest FrameType = 'Q' // host -> guest: JSON Request
	FrameReply   FrameType = 'R' // guest -> host: JSON reply, terminal
	FrameStdout  FrameType = 'O' // guest -> host: raw bytes
	FrameStderr  FrameType = 'E' // guest -> host: raw bytes
	FrameExit    FrameType = 'X' // guest -> host: JSON ExitStatus, terminal
	FrameData    FrameType = 'D' // either direction: raw file bytes
	FrameEnd     FrameType = 'Z' // host -> guest: end of data stream
	FrameError   FrameType = 'F' // guest -> host: UTF-8 error text, terminal
)

// ErrFrameTooLarge is returned when a peer announces an oversized frame.
var ErrFrameTooLarge = errors.New("proto: frame exceeds MaxFrame")

// WriteFrame writes one frame. It issues a single Write so that concurrent
// writers guarded by a mutex never interleave partial frames.
func WriteFrame(w io.Writer, t FrameType, payload []byte) error {
	if len(payload) > MaxFrame {
		return ErrFrameTooLarge
	}
	buf := make([]byte, 5+len(payload))
	buf[0] = byte(t)
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(payload)))
	copy(buf[5:], payload)
	_, err := w.Write(buf)
	return err
}

// WriteJSON marshals v and writes it as a frame of type t.
func WriteJSON(w io.Writer, t FrameType, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return WriteFrame(w, t, b)
}

// ReadFrame reads one frame.
func ReadFrame(r io.Reader) (FrameType, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[1:5])
	if n > MaxFrame {
		return 0, nil, ErrFrameTooLarge
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	return FrameType(hdr[0]), payload, nil
}

// Operation names.
const (
	OpPing         = "ping"
	OpExec         = "exec"
	OpThaw         = "thaw"
	OpWriteFile    = "write_file"
	OpReadFile     = "read_file"
	OpSessionStart = "session_start"
	OpSessionRun   = "session_run"
	OpSessionStop  = "session_stop"
)

// Request is the first frame on every connection.
type Request struct {
	Op      string          `json:"op"`
	Exec    *ExecRequest    `json:"exec,omitempty"`
	Thaw    *ThawRequest    `json:"thaw,omitempty"`
	File    *FileRequest    `json:"file,omitempty"`
	Session *SessionRequest `json:"session,omitempty"`
}

// ExecRequest runs a process in the guest.
type ExecRequest struct {
	Argv      []string `json:"argv"`
	Env       []string `json:"env,omitempty"`
	Cwd       string   `json:"cwd,omitempty"`
	Stdin     []byte   `json:"stdin,omitempty"`
	TimeoutMs int64    `json:"timeout_ms,omitempty"`
	// MaxOutput caps stdout+stderr bytes. Zero means the agent default.
	MaxOutput int64 `json:"max_output,omitempty"`
	// PidsMax caps the number of tasks in the exec's cgroup.
	PidsMax int `json:"pids_max,omitempty"`
	// Root runs the command as uid 0 inside the guest instead of the
	// unprivileged sandbox user.
	Root bool `json:"root,omitempty"`
}

// ThawRequest is sent once after a snapshot restore. A restored guest wakes up
// with the wall clock and the RNG state of the moment it was snapshotted.
type ThawRequest struct {
	UnixNanos int64  `json:"unix_nanos"`
	Entropy   []byte `json:"entropy"`
	Hostname  string `json:"hostname,omitempty"`
}

// FileRequest reads or writes a file in the guest.
type FileRequest struct {
	Path string `json:"path"`
	Mode uint32 `json:"mode,omitempty"`
}

// SessionRequest addresses a persistent Python interpreter in the guest.
type SessionRequest struct {
	ID        string `json:"id"`
	Code      string `json:"code,omitempty"`
	TimeoutMs int64  `json:"timeout_ms,omitempty"`
	MaxOutput int64  `json:"max_output,omitempty"`
}

// ExitStatus terminates an exec or session run.
type ExitStatus struct {
	Code       int     `json:"code"`
	Signal     string  `json:"signal,omitempty"`
	TimedOut   bool    `json:"timed_out,omitempty"`
	Truncated  bool    `json:"truncated,omitempty"`
	OOMKilled  bool    `json:"oom_killed,omitempty"`
	DurationMs float64 `json:"duration_ms"`
	// VMKilled is set by the host, never the guest: the agent stopped
	// answering so the control plane destroyed the whole microVM.
	VMKilled bool `json:"vm_killed,omitempty"`
}

// PingReply describes the guest.
type PingReply struct {
	Kernel   string  `json:"kernel"`
	BootID   string  `json:"boot_id"`
	UptimeMs float64 `json:"uptime_ms"`
	Sessions int     `json:"sessions"`
}

// Error formats a remote error.
type Error struct{ Msg string }

func (e *Error) Error() string { return fmt.Sprintf("guest agent: %s", e.Msg) }
