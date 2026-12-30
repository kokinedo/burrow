// Package vmm is the seam between the sandbox manager and a hypervisor.
//
// The manager only ever talks to these interfaces. The real implementation
// drives Firecracker (package firecracker); the fake (package fakevmm) runs
// the same protocol in-process so lifecycle, limit and cleanup logic can be
// tested on any OS without KVM.
package vmm

import (
	"context"
	"net"
	"time"
)

// BootSpec describes a cold boot from kernel and root filesystem.
type BootSpec struct {
	ID     string
	VCPUs  int
	MemMiB int
}

// RestoreSpec describes a start from a snapshot. The snapshot fixes the vCPU
// count and memory size, so they are not repeated here.
type RestoreSpec struct {
	ID        string
	StatePath string
	MemPath   string
	// MemMiB is the guest memory size recorded with the snapshot. It is
	// only used to size host-side limits around the VMM process.
	MemMiB int
}

// Hypervisor creates machines.
type Hypervisor interface {
	Boot(ctx context.Context, spec BootSpec) (Machine, error)
	Restore(ctx context.Context, spec RestoreSpec) (Machine, error)
}

// Machine is one running microVM.
type Machine interface {
	ID() string
	// Dial opens a stream to the guest agent. It fails fast if the agent
	// is not listening yet; callers retry.
	Dial(ctx context.Context) (net.Conn, error)
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	// Snapshot writes the device state and the full guest memory. The
	// machine must be paused.
	Snapshot(ctx context.Context, statePath, memPath string) error
	// Kill stops the machine and releases every host resource it holds
	// (process, sockets, directories). It is idempotent.
	Kill() error
	// Done is closed once the VMM process has exited, for any reason.
	Done() <-chan struct{}
	Stats() (Stats, error)
	// Timings reports how long each phase of start-up took.
	Timings() []Phase
}

// Phase is one timed step of machine start-up.
type Phase struct {
	Name     string        `json:"name"`
	Duration time.Duration `json:"-"`
	Ms       float64       `json:"ms"`
}

// Stats is host-side memory accounting for the VMM process, in kB.
type Stats struct {
	PID            int   `json:"pid"`
	RssKB          int64 `json:"rss_kb"`
	PssKB          int64 `json:"pss_kb"`
	PrivateDirtyKB int64 `json:"private_dirty_kb"`
	SharedCleanKB  int64 `json:"shared_clean_kb"`
	PrivateCleanKB int64 `json:"private_clean_kb"`
	// Page faults served from the snapshot by the userfaultfd handler, and
	// how much memory that brought in. Zero for cold boots.
	UffdFaults   int64 `json:"uffd_faults,omitempty"`
	UffdCopiedKB int64 `json:"uffd_copied_kb,omitempty"`
}
