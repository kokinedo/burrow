package agent

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestMarkerScannerAnyChunking(t *testing.T) {
	prefix := []byte("\x00\x1eBURROW:0123456789abcdef:")
	payload := []byte("hello\x00\x1eBURR not a marker \x00\x00 world\n")
	stream := append(append([]byte{}, payload...), prefix...)
	stream = append(stream, []byte("007\n")...)
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 2000; iter++ {
		m := &markerScanner{prefix: prefix}
		var got []byte
		done := false
		status := -1
		rest := stream
		for len(rest) > 0 {
			n := 1 + rng.Intn(len(rest))
			if iter == 0 {
				n = 1
			}
			out, st, d := m.feed(rest[:n])
			rest = rest[n:]
			got = append(got, out...)
			if d {
				done, status = true, st
			}
		}
		if !done || status != 7 {
			t.Fatalf("iter %d: done=%v status=%d", iter, done, status)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("iter %d: got %q want %q", iter, got, payload)
		}
	}
}

func TestMarkerScannerStreamsWithoutDelay(t *testing.T) {
	m := &markerScanner{prefix: []byte("\x00\x1eBURROW:n:")}
	out, _, done := m.feed([]byte("progress 1/3"))
	if done || string(out) != "progress 1/3" {
		t.Fatalf("plain output must pass straight through, got %q", out)
	}
	out, _, _ = m.feed([]byte("x\x00"))
	if string(out) != "x" {
		t.Fatalf("only the possible marker prefix may be held back, got %q", out)
	}
	out, _, _ = m.feed([]byte("y"))
	if string(out) != "\x00y" {
		t.Fatalf("held bytes must be released once they cannot be a marker, got %q", out)
	}
}

func TestMarkerScannerKeepsBytesAfterMarker(t *testing.T) {
	p := []byte("\x00\x1eBURROW:n:")
	m := &markerScanner{prefix: p}
	in := append(append([]byte("a"), p...), []byte("000\nnext")...)
	out, st, done := m.feed(in)
	if !done || st != 0 || string(out) != "a" {
		t.Fatalf("got %q %d %v", out, st, done)
	}
	out, _, done = m.feed(nil)
	if done || string(out) != "next" {
		t.Fatalf("leftover = %q", out)
	}
}

func TestBudget(t *testing.T) {
	b := newBudget(10)
	if n, ex := b.take(6); n != 6 || ex {
		t.Fatal(n, ex)
	}
	if n, ex := b.take(6); n != 4 || !ex {
		t.Fatal(n, ex)
	}
	if n, ex := b.take(1); n != 0 || !ex {
		t.Fatal(n, ex)
	}
	if !b.wasExceeded() {
		t.Fatal("exceeded not recorded")
	}
}
