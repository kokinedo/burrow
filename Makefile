BURROW_HOME ?= $(HOME)/.burrow
export BURROW_HOME
GOFLAGS ?= -trimpath

.PHONY: all build agent assets rootfs test test-kvm bench demo evidence clean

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
	go test -race -count=1 ./...

# Boots real microVMs. Needs /dev/kvm plus `make assets rootfs`.
test-kvm: build
	BURROW_KVM=1 go test -count=1 -timeout 20m -v ./test/kvm/

bench: build
	bin/burrow bench -out docs/results.json -md docs/RESULTS.md

# Records 7 sessions, keeps the median, rebuilds demo/data.js.
demo: build
	BURROW_BIN=bin/burrow scripts/record-demo.sh 7

# Runs the integration suite in all four configurations into docs/evidence/.
evidence:
	scripts/capture-evidence.sh

clean:
	rm -rf bin
