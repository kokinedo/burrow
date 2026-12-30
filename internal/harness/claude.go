package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// ClaudeCLI is an optional provider that shells out to a local `claude -p`.
// It exists to show the Provider seam is real; the recorded demo does not use
// it and nothing in the project depends on it.
type ClaudeCLI struct {
	Command string // default "claude"
}

func (c ClaudeCLI) Name() string { return "claude CLI (`claude -p`)" }

func (c ClaudeCLI) ask(prompt string, out any) error {
	bin := c.Command
	if bin == "" {
		bin = "claude"
	}
	cmd := exec.Command(bin, "-p", prompt)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", bin, err)
	}
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("%s: %w: %s", bin, err, strings.TrimSpace(stderr.String()))
		}
	case <-time.After(3 * time.Minute):
		_ = cmd.Process.Kill()
		return fmt.Errorf("%s timed out", bin)
	}
	// The model is asked for bare JSON; tolerate a fenced block anyway.
	s := stdout.String()
	i, j := strings.IndexAny(s, "[{"), strings.LastIndexAny(s, "]}")
	if i < 0 || j < i {
		return fmt.Errorf("no JSON in model output: %q", s)
	}
	return json.Unmarshal([]byte(s[i:j+1]), out)
}

func (c ClaudeCLI) FirstAttempt(t Task) (Candidate, error) {
	var cand Candidate
	err := c.ask(fmt.Sprintf(`You are writing Python that will be executed in a sandbox. Task: %s
Define the function %s. Reply with ONLY a JSON object: {"name": "first attempt", "rationale": "<one sentence>", "code": "<python source>"}.`, t.Prompt, t.Entry), &cand)
	return cand, err
}

func (c ClaudeCLI) Fixes(t Task, failed Candidate, output string, n int) ([]Candidate, error) {
	var cands []Candidate
	err := c.ask(fmt.Sprintf(`Task: %s
This attempt failed in the sandbox:

%s

Sandbox output:

%s

Propose %d genuinely different fixes. Each must define %s. Reply with ONLY a JSON array of objects: {"name": "<short label>", "rationale": "<one sentence>", "code": "<full python source>"}.`, t.Prompt, failed.Code, output, n, t.Entry), &cands)
	if err == nil && len(cands) == 0 {
		err = fmt.Errorf("model returned no candidates")
	}
	return cands, err
}
