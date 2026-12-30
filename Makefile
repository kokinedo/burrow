BURROW_HOME ?= $(HOME)/.burrow
export BURROW_HOME
GOFLAGS ?= -trimpath

.PHONY: all build agent assets rootfs test test-kvm bench demo clean

all: build

build: agent
	go build $(GOFLAGS) -o bin/burrow ./cmd/burrow

# The guest agent is static: it is PID 1 in a root filesystem with musl.
agent:
	CGO_ENABLED=0 GOOS=linux go build $(GOFLAGS) -ldflags "-s -w" -o bin/burrow-agent ./cmd/burrow-agent

assets:
	scripts/fetch-assets.sh

rootfs: agent
	scripts/build-rootfs.sh bin/burrow-agent

test:
	go vet ./...
	go test ./...

# Boots real microVMs. Needs /dev/kvm plus `make assets rootfs`.
test-kvm: build
	BURROW_KVM=1 go test -count=1 -timeout 20m -v ./test/kvm/

bench: build
	bin/burrow bench -out docs/results.json

demo: build
	bin/burrow demo -record demo/session.json

clean:
	rm -rf bin
