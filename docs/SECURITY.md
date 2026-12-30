# Security notes

What burrow isolates, what I tested, and what a real deployment would still
need. Every "observed" value below is copied from a test run on real microVMs;
the full output is in [`evidence/`](evidence/).

## The boundary

The guest is untrusted in its entirety: the code the agent wrote, every process
it starts, the guest kernel, and the guest agent (it shares a kernel with the
code it runs, so the host does not believe anything it says).

What separates a guest from the host is hardware virtualization (KVM) plus the
Firecracker VMM. The guest sees one read-only virtio block device, a virtio
vsock device, a virtio entropy device and a keyboard controller used for reset.
There is no network device, no writable disk, no shared filesystem, and no PCI
bus. The serial console is disabled in the guest kernel; Firecracker still
emulates the port, so the VMM's output goes to a log that the control plane
caps at 1 MiB per VM.

The host-side attack surface is therefore:

1. KVM and the CPU.
2. Firecracker's device emulation for those three virtio devices.
3. The control plane's parser for the vsock protocol: length-prefixed frames
   capped at 4 MiB, of which only the exit status is decoded as JSON.

Inside the guest there is a second, weaker layer that exists for usability, not
as a boundary: commands run as uid 1000, each in its own cgroup with a task
limit and a memory limit. It keeps a fork bomb from taking the agent down, so
the sandbox stays usable and reports a precise result. If it is defeated, the
first layer is unaffected.

## What was tested

All of these are integration tests in [`test/kvm`](../test/kvm) that boot real
microVMs. They pass in four configurations: with and without the jailer, and
with either restore backend.

| Property | How it is tested | Observed |
|---|---|---|
| No network | From inside the guest: list interfaces; connect to public IPs, the cloud metadata address and the host gateway; resolve a name; as guest root, list links and routes | Only `lo` exists. Every connect fails with `Network unreachable`. Zero routes. |
| Wall-clock timeout | Run a busy loop that first daemonises a second busy loop with `setsid`; 500 ms timeout | Stopped 502 to 508 ms in (four runs), status `timed_out`, and the daemonised process is gone too (`cgroup.kill`). The sandbox stays usable. |
| Output cap | `yes` with a 64 KiB cap | Exactly 65,536 bytes forwarded, status `truncated`, process stopped 9 to 51 ms in. |
| Output cap without trusting the guest | Unit test: a fake agent that ignores the cap and sends 5 MB | The host forwards exactly the cap and hangs up. |
| Fork bomb | `bomb() { bomb \| bomb & }; bomb` with a 64-task limit | `can't fork: Resource temporarily unavailable` in the guest; the agent stays responsive, kills the cgroup at the timeout, and a neighbouring sandbox is unaffected. |
| Memory hog | Allocate until killed in a 128 MiB guest | Killed by the guest OOM killer (exit 137, `oom_killed`) after 0.2 to 1.1 s depending on host load. The VMM's host RSS afterwards was 125 MiB: the guest cannot make its host process larger than the memory it was given. Neighbour unaffected. |
| Guest stops cooperating | As guest root, `SIGSTOP` the agent, then spin | The host's own deadline fires one grace period after the timeout (2.06 to 2.16 s in the four runs); the microVM is destroyed (`vm_killed`), no VMM process remains. |
| Guest powers off or crashes | Kill the agent from inside | The VMM exits, the manager notices and reaps the sandbox. |
| Fork isolation | Three children mutate the inherited heap and files differently | Each child sees only its own changes; the parent sees none. |
| RNG after fork | Children read `os.urandom` | Three different values: the control plane pushes fresh entropy into the guest kernel's RNG after every restore. (Firecracker's VMGenID device should trigger a reseed on this guest kernel as well; I did not test that path on its own.) |
| Cleanup | After every test, on the host | No Firecracker process, empty run directory, no snapshot files, no jailer cgroups. |
| Seccomp | Read `/proc/<vmm pid>/status` | `Seccomp: 2`: Firecracker's default filters are active with or without the jailer. |

## The jailer

Firecracker's jailer runs in WSL2 and burrow can launch every VMM through it
(`burrow serve -jailer`). `TestJailerConfinement` checks from the host that the
confinement is real rather than assumed:

| Check | Observed |
|---|---|
| User | uid and gid 64000, not root |
| PID namespace | VMM is PID 1 of its own namespace |
| Filesystem | The VMM's root contains only `dev`, its two sockets, the Firecracker binary, the kernel, the root disk and its log. No host directory is visible. |
| Cgroup | `/burrow/<sandbox id>` with `memory.max` = guest memory + 128 MiB and `pids.max` = 64 |
| Privileges | `no_new_privs` set, seccomp mode 2 |

With the uffd restore backend a jailed VMM never opens the snapshot's memory
file at all. It receives pages from the control plane through a socket inside
its jail.

The jailer makes each start slower by tens of milliseconds; the two benchmark runs disagree on how many (see [RESULTS](RESULTS.md)).

## What this does not do

These are real gaps, not formalities.

- **No host CPU limit.** A guest can keep its vCPU threads at 100%. The damage
  is bounded by vCPUs per sandbox times the sandbox cap, but there is no
  `cpu.max` on the VMM cgroup and no priority control.
- **No I/O rate limiting.** Firecracker's rate limiters for the block device are
  not configured. The root disk is read-only, so this is read load only.
- **All jailed VMMs share one uid.** Production practice is one uid per VM so
  that a VMM escape cannot signal or `ptrace` its neighbours.
- **The control plane runs as root** when it uses the jailer or the uffd
  backend. It should be split so that only a small launcher is privileged.
- **One bearer token.** There are no tenants, no per-tenant quotas and no audit
  log. The server refuses to listen beyond loopback without a token, and that is
  the extent of the access control.
- **Snapshots are sensitive and unauthenticated.** A snapshot contains the
  entire guest memory. Firecracker trusts the state file it restores, so
  snapshot files must not be writable by anything less trusted than the control
  plane. They are not encrypted or signed here.
- **Forked guests share userspace randomness.** The kernel RNG is reseeded, but
  a userspace PRNG seeded before the fork is ordinary memory and is identical in
  every child (the fork test asserts and logs this). The same applies to any
  secret or session key held in memory. Do not fork a sandbox that holds
  credentials you would not want duplicated.
- **Side channels.** Nothing here addresses cross-VM side channels beyond what
  the host kernel's mitigations provide. Untrusted code and secrets should not share a physical host.
- **Snapshot disk usage is not quota'd.** Each snapshot is as large as guest
  memory. The number of sandboxes is capped; the number of named snapshots is
  not.
- **Tested on one machine.** Everything ran under nested virtualization in
  WSL2 on one AMD CPU. It has not run on bare metal, on Intel, or on arm64.

## What a production deployment would add

Dedicated hosts for sandbox workloads. The jailer always on, with a uid per VM.
CPU and I/O limits on the VMM cgroup. A privileged launcher separated from the
API server. Authentication, tenancy and quotas in front of the API. Encrypted,
integrity-checked snapshot storage with a retention policy. If guests need
network access, a tap device per VM behind an egress proxy with an allow list,
rather than a route to the internet. A patch cadence for the host kernel and
Firecracker, since those two are the boundary.
