#!/usr/bin/env bash
# Build the guest root filesystem: Alpine + Python 3 + the burrow agent as init.
#
# Needs root (chroot, and file ownership inside the image) and e2fsprogs.
# Usage: build-rootfs.sh <path-to-burrow-agent-binary>
set -euo pipefail

AGENT="${1:?usage: build-rootfs.sh <burrow-agent binary>}"
BURROW_HOME="${BURROW_HOME:-$HOME/.burrow}"
ALPINE_VERSION="3.21.10"
ALPINE_SHA256="d225c786541b5ae5ba006ef541701d9ecc7e732bd16317c08adfb93212345efa"
SIZE_MB="${ROOTFS_SIZE_MB:-160}"

[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
command -v mkfs.ext4 >/dev/null || { echo "mkfs.ext4 not found (install e2fsprogs)" >&2; exit 1; }

mkdir -p "$BURROW_HOME/dl"
tarball="$BURROW_HOME/dl/alpine-minirootfs-$ALPINE_VERSION-x86_64.tar.gz"
if [ ! -f "$tarball" ]; then
  curl -fsSL -o "$tarball" "https://dl-cdn.alpinelinux.org/alpine/v${ALPINE_VERSION%.*}/releases/x86_64/alpine-minirootfs-$ALPINE_VERSION-x86_64.tar.gz"
fi
echo "$ALPINE_SHA256  $tarball" | sha256sum -c --quiet

root="$(mktemp -d "$BURROW_HOME/rootfs.XXXXXX")"
trap 'rm -rf "$root"' EXIT
tar -xzf "$tarball" -C "$root"

# Install Python with the image's own package manager. The build host needs
# network access; the resulting guest never gets any.
cp /etc/resolv.conf "$root/etc/resolv.conf"
chroot "$root" /sbin/apk add --no-cache python3 >/dev/null
rm -f "$root/etc/resolv.conf"
rm -rf "$root/var/cache/apk"/* "$root/usr/lib/python3"*/ensurepip

echo "sandbox:x:1000:1000:sandbox:/home/sandbox:/bin/sh" >> "$root/etc/passwd"
echo "sandbox:x:1000:" >> "$root/etc/group"
mkdir -p "$root/workspace" "$root/home/sandbox" "$root/mnt" "$root/run"
chown 1000:1000 "$root/workspace" "$root/home/sandbox"
install -m 0755 "$AGENT" "$root/sbin/burrow-agent"

out="$BURROW_HOME/rootfs.ext4"
rm -f "$out.tmp"
truncate -s "${SIZE_MB}M" "$out.tmp"
mkfs.ext4 -q -F -L burrow-root -m 0 -d "$root" "$out.tmp"
chmod 0444 "$out.tmp"
mv -f "$out.tmp" "$out"
echo "built $out ($(du -h --apparent-size "$out" | cut -f1) image, $(du -sh "$root" | cut -f1) of files)"
chroot "$root" /usr/bin/python3 --version
