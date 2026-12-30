package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/kokinedo/burrow/client"
)

// Event is one entry of a recorded session. T is milliseconds since the
// session started, taken from the host's monotonic clock when the event
// happened; nothing is re-timed afterwards.
type Event struct {
	T    float64 `json:"t"`
	Type string  `json:"type"`
	SB   string  `json:"sb,omitempty"`
	// Type-specific payload.
	Text      string             `json:"text,omitempty"`
	Stream    string             `json:"stream,omitempty"`
	Label     string             `json:"label,omitempty"`
	Code      string             `json:"code,omitempty"`
	Candidate *Candidate         `json:"candidate,omitempty"`
	Sandbox   *client.Sandbox    `json:"sandbox,omitempty"`
	Fork      *client.ForkResult `json:"fork,omitempty"`
	Exit      *client.ExitStatus `json:"exit,omitempty"`
	Ms        float64            `json:"ms,omitempty"`
	Data      map[string]any     `json:"data,omitempty"`
}

// Recording is a complete session.
type Recording struct {
	RecordedAt string            `json:"recorded_at"`
	Provider   string            `json:"provider"`
	Host       map[string]string `json:"host"`
	Task       Task              `json:"task"`
	Events     []Event           `json:"events"`
}

// Recorder collects events and optionally narrates them to a terminal.
type Recorder struct {
	mu     sync.Mutex
	start  time.Time
	events []Event
	Echo   func(Event)
}

func NewRecorder() *Recorder { return &Recorder{start: time.Now()} }

func (r *Recorder) Add(e Event) {
	r.mu.Lock()
	e.T = float64(time.Since(r.start).Microseconds()) / 1000
	r.events = append(r.events, e)
	echo := r.Echo
	r.mu.Unlock()
	if echo != nil {
		echo(e)
	}
}

// Save writes the recording as JSON.
func (r *Recorder) Save(path string, rec Recording) error {
	r.mu.Lock()
	rec.Events = r.events
	r.mu.Unlock()
	b, err := json.MarshalIndent(rec, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// Result is the outcome of a session.
type Result struct {
	Winner       string
	ForkPathMs   float64 // fork + run all candidates, wall clock
	BaselineMs   float64 // same candidates in fresh sandboxes that redo setup
	SetupMs      float64
	CandidateIDs []string
}

type runner struct {
	c   *client.Client
	rec *Recorder
}

// run executes code in a sandbox session, recording output as it streams.
func (r *runner) run(ctx context.Context, sb, label, code string, record bool) (client.ExitStatus, string, float64, error) {
	if record {
		r.rec.Add(Event{Type: "run_start", SB: sb, Label: label})
	}
	var mu sync.Mutex
	var out strings.Builder
	t := time.Now()
	st, err := r.c.Run(ctx, sb, code, 120_000, func(stream string, b []byte) {
		mu.Lock()
		out.Write(b)
		mu.Unlock()
		if record {
			r.rec.Add(Event{Type: "output", SB: sb, Stream: stream, Text: string(b)})
		}
	})
	ms := float64(time.Since(t).Microseconds()) / 1000
	if err != nil {
		return st, "", ms, err
	}
	if record {
		r.rec.Add(Event{Type: "run_end", SB: sb, Label: label, Exit: &st, Ms: ms})
	}
	return st, out.String(), ms, nil
}

// Run plays one full agent session against a burrow server.
func Run(ctx context.Context, c *client.Client, p Provider, task Task, rec *Recorder, baseline bool) (Result, error) {
	var res Result
	r := &runner{c: c, rec: rec}
	var owned []string
	defer func() {
		for _, id := range owned {
			_ = c.Destroy(context.WithoutCancel(ctx), id)
		}
	}()

	rec.Add(Event{Type: "task", Text: task.Prompt, Label: task.Title})

	// 1. A sandbox, restored from the template snapshot.
	sb, err := c.Create(ctx, client.CreateOpts{})
	if err != nil {
		return res, err
	}
	owned = append(owned, sb.ID)
	rec.Add(Event{Type: "sandbox", SB: sb.ID, Sandbox: &sb})

	// 2. Expensive setup, once.
	rec.Add(Event{Type: "code", SB: sb.ID, Label: "setup: parse the access log", Code: task.Setup})
	st, _, setupMs, err := r.run(ctx, sb.ID, "setup", task.Setup, true)
	if err != nil || st.Code != 0 {
		return res, fmt.Errorf("setup failed: %v (status %+v)", err, st)
	}
	res.SetupMs = setupMs
	if st, _, _, err = r.run(ctx, sb.ID, "tests", task.Tests, true); err != nil || st.Code != 0 {
		return res, fmt.Errorf("defining tests failed: %v (status %+v)", err, st)
	}

	// 3. First attempt.
	first, err := p.FirstAttempt(task)
	if err != nil {
		return res, fmt.Errorf("provider: %w", err)
	}
	rec.Add(Event{Type: "candidate", SB: sb.ID, Candidate: &first})
	st, out, _, err := r.run(ctx, sb.ID, first.Name, first.Code+"\ncheck("+task.Entry+")\n", true)
	if err != nil {
		return res, err
	}
	if st.Code == 0 {
		rec.Add(Event{Type: "verdict", SB: sb.ID, Label: first.Name, Text: "The first attempt passed; nothing to fork."})
		res.Winner = first.Name
		return res, nil
	}

	// 4. It failed. Ask for alternatives and fork the live sandbox.
	fixes, err := p.Fixes(task, first, out, 3)
	if err != nil {
		return res, fmt.Errorf("provider: %w", err)
	}
	rec.Add(Event{Type: "note", Text: fmt.Sprintf("The attempt failed. %d candidate fixes proposed. Forking the sandbox so each one starts from the loaded state.", len(fixes))})
	forkStart := time.Now()
	fork, err := c.Fork(ctx, sb.ID, len(fixes))
	if err != nil {
		return res, fmt.Errorf("fork: %w", err)
	}
	for _, ch := range fork.Children {
		owned = append(owned, ch.ID)
		res.CandidateIDs = append(res.CandidateIDs, ch.ID)
	}
	rec.Add(Event{Type: "fork", SB: sb.ID, Fork: &fork})

	// 5. One candidate per child, in parallel.
	type outcome struct {
		st  client.ExitStatus
		err error
	}
	outcomes := make([]outcome, len(fixes))
	var wg sync.WaitGroup
	for i, fx := range fixes {
		child := fork.Children[i].ID
		rec.Add(Event{Type: "candidate", SB: child, Candidate: &fx})
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, _, _, err := r.run(ctx, child, fx.Name, fx.Code+"\ncheck("+task.Entry+")\n", true)
			outcomes[i] = outcome{st, err}
		}()
	}
	wg.Wait()
	res.ForkPathMs = float64(time.Since(forkStart).Microseconds()) / 1000

	winner := -1
	results := map[string]any{}
	for i, o := range outcomes {
		if o.err != nil {
			return res, o.err
		}
		results[fork.Children[i].ID] = o.st.Code == 0
		if o.st.Code == 0 && winner < 0 {
			winner = i
		}
	}
	if winner < 0 {
		rec.Add(Event{Type: "verdict", Text: "No candidate passed.", Data: map[string]any{"results": results, "fork_path_ms": res.ForkPathMs}})
		return res, nil
	}
	res.Winner = fixes[winner].Name
	rec.Add(Event{Type: "verdict", SB: fork.Children[winner].ID, Label: fixes[winner].Name,
		Text: "Tests pass. Keeping this branch and discarding the others.",
		Data: map[string]any{"results": results, "fork_path_ms": res.ForkPathMs, "setup_ms": res.SetupMs}})

	// 6. The alternative without fork, measured rather than estimated:
	// three fresh sandboxes that each redo the setup before trying a fix.
	if baseline {
		t := time.Now()
		errs := make([]error, len(fixes))
		ids := make([]string, len(fixes))
		for i, fx := range fixes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				b, err := c.Create(ctx, client.CreateOpts{})
				if err != nil {
					errs[i] = err
					return
				}
				ids[i] = b.ID
				for _, code := range []string{task.Setup, task.Tests, fx.Code + "\ncheck(" + task.Entry + ")\n"} {
					if _, _, _, err := r.run(ctx, b.ID, "", code, false); err != nil {
						errs[i] = err
						return
					}
				}
			}()
		}
		wg.Wait()
		res.BaselineMs = float64(time.Since(t).Microseconds()) / 1000
		for i, id := range ids {
			if id != "" {
				owned = append(owned, id)
			}
			if errs[i] != nil {
				return res, fmt.Errorf("baseline: %w", errs[i])
			}
		}
		rec.Add(Event{Type: "baseline", Ms: res.BaselineMs,
			Text: "Same three candidates without fork: three fresh sandboxes, each repeating the setup first.",
			Data: map[string]any{"fork_path_ms": res.ForkPathMs, "baseline_ms": res.BaselineMs}})
	}
	rec.Add(Event{Type: "done", Text: fmt.Sprintf("%d sandboxes destroyed.", len(owned)), Data: map[string]any{"sandboxes": len(owned)}})
	return res, nil
}
