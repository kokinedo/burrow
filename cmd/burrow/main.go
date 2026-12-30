// burrow is the CLI and server for the burrow microVM sandbox.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"

	"github.com/kokinedo/burrow/client"
)

const usage = `burrow - microVM sandboxes for running untrusted code

Server (Linux with KVM):
  burrow serve [-addr 127.0.0.1:8103] [-jailer] [-restore uffd|file] [-no-template]
  burrow bench [-out docs/results.json] [-md docs/RESULTS.md]

Client (any OS; set BURROW_API, default http://127.0.0.1:8103):
  burrow create [-cold] [-snapshot ID] [-vcpus N] [-mem MiB]
  burrow ls
  burrow exec [-timeout ms] ID -- CMD [ARGS...]
  burrow run [-c CODE] ID [< file.py]     run Python in the persistent session
  burrow put ID GUEST_PATH < file
  burrow get ID GUEST_PATH > file
  burrow snapshot ID
  burrow snapshots
  burrow fork [-n 3] ID
  burrow rm ID...
  burrow rm-snapshot ID...
  burrow stats

Demo:
  burrow demo [-record demo/session.json]  scripted agent that forks to try fixes

Environment: BURROW_HOME (default ~/.burrow), BURROW_API, BURROW_TOKEN, BURROW_RESTORE
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, args)
	case "bench":
		err = bench(ctx, args)
	case "demo":
		err = demo(ctx, args)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		err = clientCmd(ctx, cmd, args)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "burrow:", err)
		os.Exit(1)
	}
}

func apiClient() *client.Client {
	base := os.Getenv("BURROW_API")
	if base == "" {
		base = "http://127.0.0.1:8103"
	}
	return client.New(base, os.Getenv("BURROW_TOKEN"))
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func needID(fs *flag.FlagSet) (string, error) {
	if fs.NArg() < 1 {
		return "", fmt.Errorf("sandbox ID required")
	}
	return fs.Arg(0), nil
}

func parse(fs *flag.FlagSet, args []string) error { return fs.Parse(args) }

func clientCmd(ctx context.Context, cmd string, args []string) error {
	c := apiClient()
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	out := func(stream string, b []byte) {
		if stream == "stderr" {
			os.Stderr.Write(b)
		} else {
			os.Stdout.Write(b)
		}
	}
	finish := func(st client.ExitStatus, err error) error {
		if err != nil {
			return err
		}
		var notes []string
		if st.TimedOut {
			notes = append(notes, "timed out")
		}
		if st.Truncated {
			notes = append(notes, "output truncated")
		}
		if st.OOMKilled {
			notes = append(notes, "killed by the guest OOM killer")
		}
		if st.VMKilled {
			notes = append(notes, "guest unresponsive: microVM destroyed")
		}
		if len(notes) > 0 {
			fmt.Fprintf(os.Stderr, "burrow: %s\n", strings.Join(notes, ", "))
		}
		if st.Code != 0 {
			os.Exit(st.Code & 0xff)
		}
		return nil
	}
	switch cmd {
	case "create":
		var o client.CreateOpts
		fs.BoolVar(&o.Cold, "cold", false, "boot from kernel instead of restoring the template")
		fs.StringVar(&o.Snapshot, "snapshot", "", "restore from this snapshot")
		fs.IntVar(&o.VCPUs, "vcpus", 0, "vCPUs")
		fs.IntVar(&o.MemMiB, "mem", 0, "guest memory in MiB")
		if err := parse(fs, args); err != nil {
			return err
		}
		sb, err := c.Create(ctx, o)
		if err != nil {
			return err
		}
		how := "restored"
		if sb.Cold {
			how = "cold boot"
		}
		fmt.Fprintf(os.Stderr, "%s, ready in %.1f ms\n", how, sb.ReadyMs)
		fmt.Println(sb.ID)
	case "ls":
		list, err := c.List(ctx)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tSTATE\tPARENT\tVCPU\tMEM\tREADY\tSTART")
		for _, s := range list {
			how := "restore"
			if s.Cold {
				how = "cold"
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%dM\t%.1fms\t%s\n", s.ID, s.State, dash(s.Parent), s.VCPUs, s.MemMiB, s.ReadyMs, how)
		}
		return w.Flush()
	case "exec":
		timeout := fs.Int64("timeout", 0, "timeout in ms")
		if err := parse(fs, args); err != nil {
			return err
		}
		id, err := needID(fs)
		if err != nil {
			return err
		}
		argv := fs.Args()[1:]
		if len(argv) > 0 && argv[0] == "--" {
			argv = argv[1:]
		}
		if len(argv) == 0 {
			return fmt.Errorf("command required: burrow exec ID -- CMD ARGS")
		}
		return finish(c.Exec(ctx, id, client.ExecOpts{Argv: argv, TimeoutMs: *timeout}, out))
	case "run":
		code := fs.String("c", "", "Python source (default: read stdin)")
		timeout := fs.Int64("timeout", 0, "timeout in ms")
		if err := parse(fs, args); err != nil {
			return err
		}
		id, err := needID(fs)
		if err != nil {
			return err
		}
		if *code == "" {
			b, err := io.ReadAll(os.Stdin)
			if err != nil {
				return err
			}
			*code = string(b)
		}
		return finish(c.Run(ctx, id, *code, *timeout, out))
	case "put", "get":
		if len(args) != 2 {
			return fmt.Errorf("usage: burrow %s ID GUEST_PATH", cmd)
		}
		if cmd == "put" {
			b, err := io.ReadAll(os.Stdin)
			if err != nil {
				return err
			}
			return c.WriteFile(ctx, args[0], args[1], b)
		}
		b, err := c.ReadFile(ctx, args[0], args[1])
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(b)
		return err
	case "snapshot":
		if len(args) != 1 {
			return fmt.Errorf("usage: burrow snapshot ID")
		}
		s, err := c.Snapshot(ctx, args[0])
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "%.0f MiB written in %.1f ms (sandbox paused %.1f ms)\n", float64(s.Bytes)/(1<<20), s.WriteMs, s.PauseMs+s.WriteMs+s.ResumeMs)
		fmt.Println(s.ID)
	case "snapshots":
		list, err := c.Snapshots(ctx)
		if err != nil {
			return err
		}
		return printJSON(list)
	case "fork":
		n := fs.Int("n", 3, "number of children")
		if err := parse(fs, args); err != nil {
			return err
		}
		id, err := needID(fs)
		if err != nil {
			return err
		}
		res, err := c.Fork(ctx, id, *n)
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "forked %d children in %.1f ms (snapshot %.1f ms, restore %.1f ms)\n", len(res.Children), res.TotalMs, res.SnapshotMs, res.RestoreMs)
		for _, ch := range res.Children {
			fmt.Println(ch.ID)
		}
	case "rm":
		for _, id := range args {
			if err := c.Destroy(ctx, id); err != nil {
				return err
			}
		}
	case "rm-snapshot":
		for _, id := range args {
			if err := c.DeleteSnapshot(ctx, id); err != nil {
				return err
			}
		}
	case "stats":
		st, err := c.Stats(ctx)
		if err != nil {
			return err
		}
		return printJSON(st)
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
	return nil
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
