package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/kokinedo/burrow/internal/proto"
)

// Stream names passed to an output sink.
const (
	Stdout = "stdout"
	Stderr = "stderr"
)

// Sink receives output as it is produced. It is called from a single
// goroutine; data is only valid for the duration of the call.
type Sink func(stream string, data []byte)

// ExecOptions describes a command to run in a sandbox.
type ExecOptions struct {
	Argv    []string
	Env     []string
	Cwd     string
	Stdin   []byte
	Timeout time.Duration
	Root    bool
}

func (m *Manager) clampTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return m.cfg.DefaultTimeout
	}
	if d > m.cfg.MaxTimeout {
		return m.cfg.MaxTimeout
	}
	return d
}

// Exec runs a command and streams its output to sink.
//
// Limits are enforced twice. The guest agent applies the timeout, the output
// cap and the task limit, which gives a precise result and keeps the sandbox
// usable. The host then enforces the timeout and the output cap again without
// trusting the guest: if the agent goes quiet past the deadline the microVM is
// destroyed, and bytes beyond the cap are never forwarded.
func (m *Manager) Exec(ctx context.Context, id string, opts ExecOptions, sink Sink) (proto.ExitStatus, error) {
	if len(opts.Argv) == 0 {
		return proto.ExitStatus{}, fmt.Errorf("%w: empty argv", ErrInvalid)
	}
	sb, err := m.get(id)
	if err != nil {
		return proto.ExitStatus{}, err
	}
	timeout := m.clampTimeout(opts.Timeout)
	req := &proto.Request{Op: proto.OpExec, Exec: &proto.ExecRequest{
		Argv: opts.Argv, Env: opts.Env, Cwd: opts.Cwd, Stdin: opts.Stdin,
		TimeoutMs: timeout.Milliseconds(), MaxOutput: m.cfg.MaxOutput, PidsMax: m.cfg.PidsMax, Root: opts.Root,
	}}
	sb.op.RLock()
	defer sb.op.RUnlock()
	return m.stream(ctx, sb, req, timeout, sink)
}

// Run executes Python source in the sandbox's persistent interpreter, starting
// it on first use. Variables, imports and loaded data survive between calls,
// and across snapshot, restore and fork.
func (m *Manager) Run(ctx context.Context, id, code string, timeout time.Duration, sink Sink) (proto.ExitStatus, error) {
	sb, err := m.get(id)
	if err != nil {
		return proto.ExitStatus{}, err
	}
	timeout = m.clampTimeout(timeout)
	sb.op.RLock()
	defer sb.op.RUnlock()
	if err := m.ensureSession(ctx, sb); err != nil {
		return proto.ExitStatus{}, err
	}
	req := &proto.Request{Op: proto.OpSessionRun, Session: &proto.SessionRequest{
		ID: sessionID, Code: code, TimeoutMs: timeout.Milliseconds(), MaxOutput: m.cfg.MaxOutput,
	}}
	return m.stream(ctx, sb, req, timeout, sink)
}

const sessionID = "main"

func (m *Manager) ensureSession(ctx context.Context, sb *sandbox) error {
	m.mu.Lock()
	have := sb.info.Session
	m.mu.Unlock()
	if have {
		return nil
	}
	_, err := roundTrip(ctx, sb.m, &proto.Request{Op: proto.OpSessionStart, Session: &proto.SessionRequest{ID: sessionID}}, 10*time.Second)
	if err != nil {
		return fmt.Errorf("start session: %w", err)
	}
	m.mu.Lock()
	sb.info.Session = true
	m.mu.Unlock()
	return nil
}

// stream sends req and relays output frames until the terminal frame.
func (m *Manager) stream(ctx context.Context, sb *sandbox, req *proto.Request, timeout time.Duration, sink Sink) (proto.ExitStatus, error) {
	start := time.Now()
	c, err := sb.m.Dial(ctx)
	if err != nil {
		return proto.ExitStatus{}, fmt.Errorf("connect to agent: %w", err)
	}
	defer c.Close()
	// Closing the connection is the cancel signal: the agent kills the
	// process tree when the host hangs up.
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()

	_ = c.SetDeadline(time.Now().Add(timeout + m.cfg.KillGrace))
	if err := proto.WriteJSON(c, proto.FrameRequest, req); err != nil {
		return proto.ExitStatus{}, fmt.Errorf("send request: %w", err)
	}
	remaining := m.cfg.MaxOutput
	for {
		t, p, err := proto.ReadFrame(c)
		if err != nil {
			if ctx.Err() != nil {
				return proto.ExitStatus{}, ctx.Err()
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				// The agent was told the deadline and had KillGrace
				// to report. It did not, so the guest is wedged or
				// hostile. The VM boundary is the limit of last
				// resort: destroy it.
				m.mu.Lock()
				m.vmKills++
				m.mu.Unlock()
				m.log.Warn("agent unresponsive past deadline; destroying microVM", "id", sb.info.ID)
				_ = m.Destroy(sb.info.ID)
				return proto.ExitStatus{Code: -1, TimedOut: true, VMKilled: true, DurationMs: msSince(start)}, nil
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe) {
				return proto.ExitStatus{}, fmt.Errorf("sandbox %s went away during the operation", sb.info.ID)
			}
			return proto.ExitStatus{}, err
		}
		switch t {
		case proto.FrameStdout, proto.FrameStderr:
			if int64(len(p)) > remaining {
				// The agent already stops at the cap; getting here
				// means the guest is not playing by the rules.
				if remaining > 0 && sink != nil {
					sink(streamName(t), p[:remaining])
				}
				c.Close()
				return proto.ExitStatus{Code: -1, Truncated: true, DurationMs: msSince(start)}, nil
			}
			remaining -= int64(len(p))
			if sink != nil && len(p) > 0 {
				sink(streamName(t), p)
			}
		case proto.FrameExit:
			var st proto.ExitStatus
			if err := json.Unmarshal(p, &st); err != nil {
				return proto.ExitStatus{}, fmt.Errorf("bad exit frame: %w", err)
			}
			st.VMKilled = false // only the host may claim this
			return st, nil
		case proto.FrameError:
			return proto.ExitStatus{}, &proto.Error{Msg: string(p)}
		default:
			return proto.ExitStatus{}, fmt.Errorf("unexpected frame %q from agent", byte(t))
		}
	}
}

func streamName(t proto.FrameType) string {
	if t == proto.FrameStderr {
		return Stderr
	}
	return Stdout
}

// WriteFile writes data to an absolute path in the sandbox.
func (m *Manager) WriteFile(ctx context.Context, id, path string, data []byte, mode uint32) error {
	sb, err := m.get(id)
	if err != nil {
		return err
	}
	sb.op.RLock()
	defer sb.op.RUnlock()
	c, err := sb.m.Dial(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	if err := proto.WriteJSON(c, proto.FrameRequest, &proto.Request{Op: proto.OpWriteFile, File: &proto.FileRequest{Path: path, Mode: mode}}); err != nil {
		return err
	}
	for len(data) > 0 {
		n := len(data)
		if n > 256<<10 {
			n = 256 << 10
		}
		if err := proto.WriteFrame(c, proto.FrameData, data[:n]); err != nil {
			return err
		}
		data = data[n:]
	}
	if err := proto.WriteFrame(c, proto.FrameEnd, nil); err != nil {
		return err
	}
	t, p, err := proto.ReadFrame(c)
	if err != nil {
		return err
	}
	if t == proto.FrameError {
		return &proto.Error{Msg: string(p)}
	}
	return nil
}

// ReadFile reads a file from the sandbox, refusing anything over max bytes.
func (m *Manager) ReadFile(ctx context.Context, id, path string, max int64) ([]byte, error) {
	sb, err := m.get(id)
	if err != nil {
		return nil, err
	}
	sb.op.RLock()
	defer sb.op.RUnlock()
	c, err := sb.m.Dial(ctx)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	if err := proto.WriteJSON(c, proto.FrameRequest, &proto.Request{Op: proto.OpReadFile, File: &proto.FileRequest{Path: path}}); err != nil {
		return nil, err
	}
	var out []byte
	for {
		t, p, err := proto.ReadFrame(c)
		if err != nil {
			return nil, err
		}
		switch t {
		case proto.FrameData:
			if int64(len(out)+len(p)) > max {
				return nil, fmt.Errorf("%w: file is larger than %d bytes", ErrInvalid, max)
			}
			out = append(out, p...)
		case proto.FrameReply:
			return out, nil
		case proto.FrameError:
			return nil, &proto.Error{Msg: string(p)}
		default:
			return nil, fmt.Errorf("unexpected frame %q from agent", byte(t))
		}
	}
}
