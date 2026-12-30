//go:build !linux

package main

import (
	"context"
	"errors"

	"github.com/kokinedo/burrow/client"
)

var errLinuxOnly = errors.New("this command drives KVM and only runs on Linux; on other systems point BURROW_API at a burrow server")

func serve(context.Context, []string) error { return errLinuxOnly }
func bench(context.Context, []string) error { return errLinuxOnly }

// localServer is used by `burrow demo` when no API address is given.
func localServer(context.Context, bool) (*client.Client, func(), map[string]string, error) {
	return nil, nil, nil, errLinuxOnly
}
