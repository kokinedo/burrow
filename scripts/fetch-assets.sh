#!/usr/bin/env bash
# Download Firecracker and a guest kernel into $BURROW_HOME.
#
# Everything is pinned and checksum-verified. Nothing is installed system-wide.
set -euo pipefail

BURROW_HOME="${BURROW_HOME:-$HOME/.burrow}"
FC_VERSION="${FC_VERSION:-v1.19.0}"
FC_SHA256="${FC_SHA256:-400ed33374acad0ab938d0462bfcc4b86a972ea0ae36c8caaab2cf9dc9df5d4a}" # v1.19.0 x86_64 release tarball
ARCH="$(uname -m)"
[ "$ARCH" = "x86_64" ] || { echo "only x86_64 is supported by this script" >&2; exit 1; }

# The guest kernel is the one Firecracker's own CI boots.
KERNEL_URL="https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.15/x86_64/vmlinux-6.1.155"
KERNEL_SHA256="e20e46d0c36c55c0d1014eb20576171b3f3d922260d9f792017aeff53af3d4f2"

mkdir -p "$BURROW_HOME/bin" "$BURROW_HOME/dl"
cd "$BURROW_HOME/dl"

if [ ! -x "$BURROW_HOME/bin/firecracker" ]; then
  echo "fetching firecracker $FC_VERSION"
  tgz="firecracker-$FC_VERSION-$ARCH.tgz"
  curl -fsSL -o "$tgz" "https://github.com/firecracker-microvm/firecracker/releases/download/$FC_VERSION/$tgz"
  echo "$FC_SHA256  $tgz" | sha256sum -c --quiet
  tar xzf "$tgz"
  rel="release-$FC_VERSION-$ARCH"
  (cd "$rel" && sha256sum -c SHA256SUMS --ignore-missing --quiet)
  install -m 0755 "$rel/firecracker-$FC_VERSION-$ARCH" "$BURROW_HOME/bin/firecracker"
  install -m 0755 "$rel/jailer-$FC_VERSION-$ARCH" "$BURROW_HOME/bin/jailer"
  rm -rf "$tgz" "$rel"
fi

if [ ! -f "$BURROW_HOME/vmlinux" ]; then
  echo "fetching guest kernel"
  curl -fsSL -o vmlinux "$KERNEL_URL"
  echo "$KERNEL_SHA256  vmlinux" | sha256sum -c --quiet
  install -m 0444 vmlinux "$BURROW_HOME/vmlinux"
  rm -f vmlinux
fi

"$BURROW_HOME/bin/firecracker" --version | head -1
ls -la "$BURROW_HOME/vmlinux"
