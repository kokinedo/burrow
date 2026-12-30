// Package client is a Go client for the burrow HTTP API.
package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/kokinedo/burrow/internal/api"
	"github.com/kokinedo/burrow/internal/proto"
	"github.com/kokinedo/burrow/internal/sandbox"
	"github.com/kokinedo/burrow/internal/vmm"
)

// Re-exported API types.
type (
	Sandbox    = sandbox.Info
	Snapshot   = sandbox.SnapshotInfo
	ForkResult = sandbox.ForkResult
	Stats      = sandbox.Stats
	ExitStatus = proto.ExitStatus
	VMMStats   = vmm.Stats
	CreateOpts = api.CreateRequest
	ExecOpts   = api.ExecRequest
)

// Output receives streamed output. stream is "stdout" or "stderr".
type Output func(stream string, data []byte)

// Client talks to a burrow server.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// New returns a client for base, e.g. "http://127.0.0.1:8103".
func New(base, token string) *Client {
	return &Client{Base: strings.TrimRight(base, "/"), Token: token, HTTP: &http.Client{}}
}

func (c *Client) do(ctx context.Context, method, path string, body any, raw []byte) (*http.Response, error) {
	var rd io.Reader
	if raw != nil {
		rd = bytes.NewReader(raw)
	} else if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, rd)
	if err != nil {
		return nil, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		var e struct {
			Error string `json:"error"`
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if json.Unmarshal(b, &e) == nil && e.Error != "" {
			return nil, fmt.Errorf("%s (HTTP %d)", e.Error, resp.StatusCode)
		}
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return resp, nil
}

func (c *Client) json(ctx context.Context, method, path string, body, out any) error {
	resp, err := c.do(ctx, method, path, body, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) Create(ctx context.Context, o CreateOpts) (Sandbox, error) {
	var s Sandbox
	return s, c.json(ctx, "POST", "/v1/sandboxes", o, &s)
}

func (c *Client) List(ctx context.Context) ([]Sandbox, error) {
	var s []Sandbox
	return s, c.json(ctx, "GET", "/v1/sandboxes", nil, &s)
}

func (c *Client) Destroy(ctx context.Context, id string) error {
	return c.json(ctx, "DELETE", "/v1/sandboxes/"+id, nil, nil)
}

func (c *Client) Snapshot(ctx context.Context, id string) (Snapshot, error) {
	var s Snapshot
	return s, c.json(ctx, "POST", "/v1/sandboxes/"+id+"/snapshot", nil, &s)
}

func (c *Client) Snapshots(ctx context.Context) ([]Snapshot, error) {
	var s []Snapshot
	return s, c.json(ctx, "GET", "/v1/snapshots", nil, &s)
}

func (c *Client) DeleteSnapshot(ctx context.Context, id string) error {
	return c.json(ctx, "DELETE", "/v1/snapshots/"+id, nil, nil)
}

func (c *Client) Fork(ctx context.Context, id string, n int) (ForkResult, error) {
	var r ForkResult
	return r, c.json(ctx, "POST", "/v1/sandboxes/"+id+"/fork", api.ForkRequest{Count: n}, &r)
}

func (c *Client) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	return s, c.json(ctx, "GET", "/v1/stats", nil, &s)
}

func (c *Client) VMMStats(ctx context.Context, id string) (VMMStats, error) {
	var s VMMStats
	return s, c.json(ctx, "GET", "/v1/sandboxes/"+id+"/stats", nil, &s)
}

func (c *Client) WriteFile(ctx context.Context, id, path string, data []byte) error {
	if data == nil {
		data = []byte{}
	}
	resp, err := c.do(ctx, "PUT", "/v1/sandboxes/"+id+"/files?path="+url.QueryEscape(path), nil, data)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (c *Client) ReadFile(ctx context.Context, id, path string) ([]byte, error) {
	resp, err := c.do(ctx, "GET", "/v1/sandboxes/"+id+"/files?path="+url.QueryEscape(path), nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// Exec runs argv in the sandbox, streaming output to out.
func (c *Client) Exec(ctx context.Context, id string, o ExecOpts, out Output) (ExitStatus, error) {
	return c.stream(ctx, "/v1/sandboxes/"+id+"/exec", o, out)
}

// Run executes Python source in the sandbox's persistent interpreter.
func (c *Client) Run(ctx context.Context, id, code string, timeoutMs int64, out Output) (ExitStatus, error) {
	return c.stream(ctx, "/v1/sandboxes/"+id+"/run", api.RunRequest{Code: code, TimeoutMs: timeoutMs}, out)
}

func (c *Client) stream(ctx context.Context, path string, body any, out Output) (ExitStatus, error) {
	resp, err := c.do(ctx, "POST", path, body, nil)
	if err != nil {
		return ExitStatus{}, err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	var event string
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			event = line[len("event: "):]
		case strings.HasPrefix(line, "data: "):
			data := []byte(line[len("data: "):])
			switch event {
			case "stdout", "stderr":
				var ev api.OutputEvent
				if err := json.Unmarshal(data, &ev); err != nil {
					return ExitStatus{}, err
				}
				b := []byte(ev.Text)
				if ev.B64 != "" {
					b, _ = base64.StdEncoding.DecodeString(ev.B64)
				}
				if out != nil {
					out(event, b)
				}
			case "exit":
				var st ExitStatus
				return st, json.Unmarshal(data, &st)
			case "error":
				var e struct {
					Error string `json:"error"`
				}
				_ = json.Unmarshal(data, &e)
				return ExitStatus{}, fmt.Errorf("%s", e.Error)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return ExitStatus{}, err
	}
	return ExitStatus{}, io.ErrUnexpectedEOF
}
