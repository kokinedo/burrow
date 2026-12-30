//go:build !linux

package agent

import (
	"fmt"
	"os"
)

// Main only does something inside a Linux guest.
func Main() {
	fmt.Fprintln(os.Stderr, "burrow-agent only runs as init inside a burrow microVM (linux)")
	os.Exit(2)
}
