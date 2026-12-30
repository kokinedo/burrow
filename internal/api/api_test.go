package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kokinedo/burrow/client"
	"github.com/kokinedo/burrow/internal/api"
	"github.com/kokinedo/burrow/internal/sandbox"
	"github.com/kokinedo/burrow/internal/vmm/fakevmm"
)

func serve(t *testing.T, token string) (*client.Client, *fakevmm.Hypervisor) {
	t.Helper()
	hv := fakevmm.New()
	m, err := sandbox.New(sandbox.Config{Hypervisor: hv, SnapshotDir: t.TempDir(), MaxSandboxes: 4, DefaultMemMiB: 128, KillGrace: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer((&api.Server{M: m, Token: token}).Handler())
	t.Cleanup(func() { ts.Close(); m.Close() })
	return client.New(ts.URL, token), hv
}

func TestEndToEnd(t *testing.T) {
	c, hv := serve(t, "")
	ctx := context.Background()
	sb, err := c.Create(ctx, client.CreateOpts{})
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	st, err := c.Exec(ctx, sb.ID, client.ExecOpts{Argv: []string{"echo", "over", "sse"}}, func(s string, b []byte) { out.WriteString(s + ":" + string(b)) })
	if err != nil || st.Code != 0 || out.String() != "stdout:over sse\n" {
		t.Fatalf("exec: %q %+v %v", out.String(), st, err)
	}
	if st, err = c.Exec(ctx, sb.ID, client.ExecOpts{Argv: []string{"fail", "9"}}, nil); err != nil || st.Code != 9 {
		t.Fatalf("exit code: %+v %v", st, err)
	}
	if err := c.WriteFile(ctx, sb.ID, "/workspace/f", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if b, err := c.ReadFile(ctx, sb.ID, "/workspace/f"); err != nil || string(b) != "payload" {
		t.Fatalf("file: %q %v", b, err)
	}
	res, err := c.Fork(ctx, sb.ID, 2)
	if err != nil || len(res.Children) != 2 {
		t.Fatalf("fork: %+v %v", res, err)
	}
	out.Reset()
	if _, err := c.Run(ctx, res.Children[0].ID, "x = 1", 0, func(_ string, b []byte) { out.Write(b) }); err != nil || out.String() != "ran: x = 1" {
		t.Fatalf("run: %q %v", out.String(), err)
	}
	list, _ := c.List(ctx)
	if len(list) != 3 {
		t.Fatalf("list: %d", len(list))
	}
	// Capacity is 4: one more fits, the next is refused with 429.
	if _, err := c.Create(ctx, client.CreateOpts{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create(ctx, client.CreateOpts{}); err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatalf("over capacity: %v", err)
	}
	for _, s := range list {
		if err := c.Destroy(ctx, s.ID); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Destroy(ctx, sb.ID); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("destroy twice: %v", err)
	}
	if hv.Live() != 1 {
		t.Fatalf("live machines = %d", hv.Live())
	}
}

func TestClientDisconnectCancelsExec(t *testing.T) {
	c, _ := serve(t, "")
	sb, _ := c.Create(context.Background(), client.CreateOpts{})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Exec(ctx, sb.ID, client.ExecOpts{Argv: []string{"hang"}, TimeoutMs: 60_000}, nil)
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("err=%v after %v", err, time.Since(start))
	}
	// The sandbox survives a cancelled exec and is immediately usable.
	if st, err := c.Exec(context.Background(), sb.ID, client.ExecOpts{Argv: []string{"echo", "ok"}}, nil); err != nil || st.Code != 0 {
		t.Fatalf("after cancel: %+v %v", st, err)
	}
}

func TestAuthAndValidation(t *testing.T) {
	c, _ := serve(t, "s3cret")
	ctx := context.Background()
	if _, err := client.New(c.Base, "").List(ctx); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("no token: %v", err)
	}
	if _, err := client.New(c.Base, "wrong").List(ctx); err == nil {
		t.Fatal("wrong token accepted")
	}
	if _, err := c.List(ctx); err != nil {
		t.Fatal(err)
	}
	resp, _ := http.Get(c.Base + "/healthz")
	if resp.StatusCode != 200 {
		t.Fatal("healthz must not need a token")
	}
	if _, err := c.Create(ctx, client.CreateOpts{VCPUs: 64}); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("bad shape: %v", err)
	}
	if _, err := c.Exec(ctx, "sb-nope", client.ExecOpts{Argv: []string{"echo"}}, nil); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("unknown sandbox: %v", err)
	}
}
