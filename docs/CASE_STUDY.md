# burrow: forking a live microVM so an agent can try several fixes at once

## The problem

Code written by a model has to run somewhere, and a container is a thin wall:
it shares the host kernel. The usual answer
is a microVM. I wanted to build the part that comes after isolation.

An agent rarely fails on its first command. It fails after it has loaded data,
installed things and reproduced a bug, and then it has three ideas for a fix.
Trying them one after another in the same sandbox means each attempt runs in
the mess left by the previous one. Trying them in three fresh sandboxes means
redoing the expensive setup three times. I wanted a third option: stop the
sandbox at the moment of failure and continue from that exact state in three
independent copies.

## What I built

burrow is a Go control plane that runs each sandbox as a Firecracker microVM.
A static Go binary is PID 1 in the guest. It mounts a tmpfs overlay over a
shared read-only root disk and serves commands over vsock, each one as an
unprivileged user in its own cgroup. There is no network device. The control
plane exposes an HTTP API that streams output, and a CLI.

The decision that made everything else simple was to keep all guest writes in
memory. Because the overlay is tmpfs, a memory snapshot is the entire machine:
files, processes and a live Python interpreter. There is no disk image to copy.
Fork is then: pause the parent, write its memory to a file, resume it, and
start N new VMMs from that file.

The host treats the guest as hostile, including my own agent inside it.
Timeouts and output caps are enforced by the agent for precision and again by
the host, which destroys the microVM if the guest stops answering. The manager
is tested against a fake hypervisor (38 unit tests, race detector on) and
against real microVMs (13 integration tests, run in four configurations). Both
suites end by asserting that nothing is left on the host.

## The part that did not work at first

All numbers below were measured under nested virtualization (KVM inside WSL2 on
a Ryzen 9 7900X), on a machine that was doing other work at the same time.
They are slower and noisier than bare metal would be.

Restoring a snapshot took about 25 ms against about 130 ms for a cold boot, and
forking into three children took about 175 ms. Then I ran my own demo and the
fork path lost. Three forked children took longer to run their tests than three
fresh sandboxes took to redo the setup from nothing.

The children were slow only the first time they touched inherited data. A walk
over a heap the parent had built took around two seconds in a child and tens of
milliseconds the second time. The memory file was fully in the page cache, so it was not disk. Small probes
showed the pattern: reading an inherited page was cheap, writing to an untouched page
was cheap, but writing to a page that had already been read was several times
more expensive per page. Firecracker restores by mapping the memory file
`MAP_PRIVATE`. A read fault maps the page cache page read-only. A later write
has to break that mapping and copy the page, and under nested virtualization
that second fault is very slow. CPython does exactly this to every object it
looks at, because reading an object updates its reference count.

I replaced the restore path with a userfaultfd handler in the control plane.
Firecracker hands it the guest memory region, and on any fault the handler
copies 64 pages from the snapshot into the guest as private writable memory, so
there is no second fault. In the benchmark the first walk over an inherited
heap of 400,000 objects dropped from 2442 ms to 169 ms in one run and from
1439 ms to 415 ms in another. The size of the gain varies with host load; the
direction did not. In the recorded demo the fork path now takes 507 ms against
1510 ms for three fresh sandboxes. It won in all seven recordings of that
batch. In an earlier, noisier batch of three, one run was a tie.

This has a price and I kept both backends so it can be measured. With the file
mapping, pages a guest only reads are shared between every VM restored from
the same snapshot, and an idle restored VM costs about 4 MiB of host memory.
With userfaultfd every touched page is a private copy and the same VM costs
about 41 MiB. For a fleet of mostly idle sandboxes the file backend is the
better choice. For fork it is not.

## What is real and what is not

The microVMs, the isolation tests, the jailer integration and every number in
`RESULTS.md` are real and reproducible with one command. The demo page replays
a recorded session and says so. The agent in it is scripted: the three
candidate fixes are fixed text. The executions are not.

Things I did not do. Snapshots are full, not incremental, so a fork pauses the
parent for roughly 130 to 320 ms while 256 MiB is written. There is no host CPU
or I/O rate limiting. There is no warm pool: every start pays the restore.
Children of a fork share any userspace random state, which the tests document
rather than fix. There is one API token and no tenancy. It has only run on one
machine, and never on bare metal.

## What I would do next

Diff snapshots, so that a fork writes only the pages dirtied since the last
one. That attacks the largest remaining cost. After that, a prefetch
list for the userfaultfd handler, recorded from the pages earlier children
touched.
