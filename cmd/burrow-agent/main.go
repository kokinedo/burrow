// burrow-agent is the guest side of burrow. It is PID 1 inside the microVM:
// it mounts the filesystems, then serves exec requests from the host over
// vsock. It is built as a static binary and baked into the root filesystem.
package main

import "github.com/kokinedo/burrow/internal/agent"

func main() { agent.Main() }
