# Source this inside WSL to use the project-local toolchain (author's setup).
export PATH=/root/burrow-work/toolchain/go/bin:$PATH
export GOCACHE=/root/burrow-work/gocache GOMODCACHE=/root/burrow-work/gomod GOFLAGS=-buildvcs=false
export BURROW_HOME=/root/burrow-work/home
cd /mnt/c/Users/kloudski/Documents/Code/burrow
