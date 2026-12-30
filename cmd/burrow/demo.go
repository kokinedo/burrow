package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/kokinedo/burrow/client"
	"github.com/kokinedo/burrow/internal/harness"
)

const (
	dim   = "\x1b[2m"
	bold  = "\x1b[1m"
	red   = "\x1b[31m"
	green = "\x1b[32m"
	cyan  = "\x1b[36m"
	reset = "\x1b[0m"
)

func demo(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	record := fs.String("record", "", "write the session recording to this JSON file")
	apiAddr := fs.String("api", os.Getenv("BURROW_API"), "burrow server to use (default: start one in-process)")
	provider := fs.String("provider", "scripted", "scripted | claude")
	jailer := fs.Bool("jailer", false, "with the in-process server: run VMMs under the jailer")
	noBaseline := fs.Bool("no-baseline", false, "skip measuring the no-fork baseline")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var c *client.Client
	host := map[string]string{}
	if *apiAddr != "" {
		c = client.New(*apiAddr, os.Getenv("BURROW_TOKEN"))
	} else {
		lc, stop, info, err := localServer(ctx, *jailer)
		if err != nil {
			return err
		}
		defer stop()
		c, host = lc, info
	}
	var p harness.Provider = harness.Scripted{}
	if *provider == "claude" {
		p = harness.ClaudeCLI{}
	}

	rec := harness.NewRecorder()
	short := func(id string) string { return strings.TrimPrefix(id, "sb-")[:6] }
	rec.Echo = func(e harness.Event) {
		ts := fmt.Sprintf("%s%8.1fms%s ", dim, e.T, reset)
		switch e.Type {
		case "task":
			fmt.Printf("%s%sTASK%s %s\n", ts, bold, reset, e.Text)
		case "sandbox":
			fmt.Printf("%s%ssandbox %s ready in %.1f ms%s (restored from snapshot: %v)\n", ts, cyan, e.SB, e.Sandbox.ReadyMs, reset, !e.Sandbox.Cold)
		case "candidate":
			fmt.Printf("%s%s[%s] %s%s %s- %s%s\n", ts, bold, short(e.SB), e.Candidate.Name, reset, dim, e.Candidate.Rationale, reset)
		case "output":
			if strings.TrimRight(e.Text, "\n") == "" {
				break
			}
			for _, line := range strings.Split(strings.TrimRight(e.Text, "\n"), "\n") {
				col := ""
				if e.Stream == "stderr" {
					col = red
				}
				fmt.Printf("%s%s[%s]%s %s%s%s\n", ts, dim, short(e.SB), reset, col, line, reset)
			}
		case "run_end":
			col, word := green, "ok"
			if e.Exit.Code != 0 {
				col, word = red, fmt.Sprintf("exit %d", e.Exit.Code)
			}
			fmt.Printf("%s%s[%s]%s %s%s%s %s(%.1f ms)%s\n", ts, dim, short(e.SB), reset, col, word, reset, dim, e.Ms, reset)
		case "note", "baseline", "done":
			fmt.Printf("%s%s%s%s\n", ts, dim, e.Text, reset)
		case "fork":
			fmt.Printf("%s%sFORK %s -> %d children in %.1f ms%s (snapshot %.1f ms, restore %.1f ms)\n", ts, cyan, e.SB, len(e.Fork.Children), e.Fork.TotalMs, reset, e.Fork.SnapshotMs, e.Fork.RestoreMs)
		case "verdict":
			fmt.Printf("%s%s%sWINNER %s%s %s\n", ts, bold, green, e.Label, reset, e.Text)
		}
	}
	res, err := harness.Run(ctx, c, p, harness.LatencyTask, rec, !*noBaseline)
	if err != nil {
		return err
	}
	fmt.Printf("\nsetup took %.0f ms once. fork + 3 candidates: %.0f ms.", res.SetupMs, res.ForkPathMs)
	if res.BaselineMs > 0 {
		fmt.Printf(" Without fork (3 fresh sandboxes redoing setup): %.0f ms.", res.BaselineMs)
	}
	fmt.Println()
	if *record != "" {
		err := rec.Save(*record, harness.Recording{
			RecordedAt: time.Now().UTC().Format(time.RFC3339), Provider: p.Name(), Host: host, Task: harness.LatencyTask,
		})
		if err != nil {
			return err
		}
		fmt.Println("recording written to", *record)
	}
	return nil
}
