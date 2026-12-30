package agent

import (
	"bytes"
	"sync"
)

// markerScanner splits a byte stream at an in-band end-of-run marker.
//
// A persistent interpreter keeps its stdout and stderr pipes open across runs,
// so "the run is over" cannot be signalled by EOF. Instead the interpreter
// writes a marker carrying a per-run random nonce to each stream once the run
// finishes. Because the marker travels in the same pipe as the output, every
// byte written before it (including output of subprocesses that inherited the
// pipe) is delivered before the run is reported complete.
//
// Bytes are forwarded as soon as they cannot be part of a marker, so output
// still streams; only a trailing partial marker prefix is ever held back.
type markerScanner struct {
	prefix []byte
	buf    []byte
}

const markerTail = 4 // three status digits and a newline

// feed consumes p. It returns the bytes that are safe to emit and, if the
// marker was found, done=true with the run status. Bytes after a marker stay
// buffered for the next run.
func (m *markerScanner) feed(p []byte) (out []byte, status int, done bool) {
	m.buf = append(m.buf, p...)
	if len(m.prefix) == 0 {
		out, m.buf = m.buf, nil
		return out, 0, false
	}
	if i := bytes.Index(m.buf, m.prefix); i >= 0 {
		end := i + len(m.prefix) + markerTail
		if len(m.buf) < end {
			out = append([]byte(nil), m.buf[:i]...)
			m.buf = append(m.buf[:0], m.buf[i:]...)
			return out, 0, false
		}
		d := m.buf[i+len(m.prefix) : end-1]
		status = int(d[0]-'0')*100 + int(d[1]-'0')*10 + int(d[2]-'0')
		out = append([]byte(nil), m.buf[:i]...)
		m.buf = append(m.buf[:0], m.buf[end:]...)
		return out, status, true
	}
	// Hold back the longest suffix that could still grow into the marker.
	keep := 0
	max := len(m.prefix) - 1
	if max > len(m.buf) {
		max = len(m.buf)
	}
	for k := max; k > 0; k-- {
		if bytes.HasPrefix(m.prefix, m.buf[len(m.buf)-k:]) {
			keep = k
			break
		}
	}
	cut := len(m.buf) - keep
	out = append([]byte(nil), m.buf[:cut]...)
	m.buf = append(m.buf[:0], m.buf[cut:]...)
	return out, 0, false
}

// budget is a byte allowance shared by the stdout and stderr of one run.
type budget struct {
	mu        sync.Mutex
	remaining int64
	exceeded  bool
}

func newBudget(n int64) *budget { return &budget{remaining: n} }

// take returns how many of n bytes may be forwarded. Once the allowance is
// used up it reports exceeded exactly once per call that crosses the line or
// follows it.
func (b *budget) take(n int) (allowed int, exceeded bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if int64(n) <= b.remaining {
		b.remaining -= int64(n)
		return n, false
	}
	allowed = int(b.remaining)
	b.remaining = 0
	b.exceeded = true
	return allowed, true
}

func (b *budget) wasExceeded() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.exceeded
}
