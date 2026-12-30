//go:build linux

package agent

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/kokinedo/burrow/internal/proto"
)

// Main is the entry point of the guest binary. As PID 1 it prepares the
// machine, starts a second copy of itself as the server, and then does the one
// job only PID 1 can do: reap orphans. Keeping the reaper and the server in
// separate processes means the server can use os/exec normally without a
// wait4(-1) loop stealing its children's exit statuses.
func Main() {
	log.SetFlags(0)
	log.SetPrefix("burrow-agent: ")
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		if err := serveVsock(proto.AgentPort); err != nil {
			log.Fatalf("serve: %v", err)
		}
		return
	}
	if os.Getpid() != 1 {
		fmt.Fprintln(os.Stderr, "burrow-agent must run as PID 1 inside a burrow microVM")
		os.Exit(2)
	}
	if err := setupMachine(); err != nil {
		log.Printf("init: %v", err)
		powerOff()
	}
	child := exec.Command("/proc/self/exe", "serve")
	child.Stdin = nil
	child.Stdout = os.Stderr
	child.Stderr = os.Stderr
	child.Env = baseEnv()
	if err := child.Start(); err != nil {
		log.Printf("init: start server: %v", err)
		powerOff()
	}
	for {
		var ws unix.WaitStatus
		pid, err := unix.Wait4(-1, &ws, 0, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil || pid == child.Process.Pid {
			log.Printf("init: server exited (%v, status %#x); shutting down", err, int(ws))
			powerOff()
		}
	}
}

func powerOff() {
	unix.Sync()
	// With reboot=k on the kernel command line a restart pulses the i8042
	// reset line, which Firecracker treats as "guest is done" and exits.
	_ = unix.Reboot(unix.LINUX_REBOOT_CMD_RESTART)
	select {}
}

func baseEnv() []string {
	return []string{
		"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOME=/root",
		"LANG=C.UTF-8",
		"PYTHONDONTWRITEBYTECODE=1",
	}
}

func mount(src, dst, fstype string, flags uintptr, data string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil && !os.IsExist(err) {
		// The lower root is read-only; the mount point must already exist.
		if _, serr := os.Stat(dst); serr != nil {
			return fmt.Errorf("mkdir %s: %w", dst, err)
		}
	}
	if err := unix.Mount(src, dst, fstype, flags, data); err != nil {
		return fmt.Errorf("mount %s on %s: %w", fstype, dst, err)
	}
	return nil
}

// setupMachine turns the read-only root disk into a writable system.
//
// The root block device is shared, read-only, by every microVM on the host.
// All writes go to an overlay whose upper layer is a tmpfs, i.e. guest RAM.
// That choice is what makes fork cheap and exact: a memory snapshot captures
// the complete filesystem state, and there is no per-VM disk image to copy.
func setupMachine() error {
	memKB := memTotalKB()
	overlayKB := memKB / 2
	if v := cmdlineValue("burrow.overlay_kb"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			overlayKB = n
		}
	}
	// /proc is needed to read meminfo and cmdline; mount it on the lower
	// root first, it is remounted in the new root below.
	if err := mount("tmpfs", "/mnt", "tmpfs", unix.MS_NOSUID|unix.MS_NODEV,
		fmt.Sprintf("size=%dk,mode=755", overlayKB)); err != nil {
		return err
	}
	for _, d := range []string{"/mnt/upper", "/mnt/work", "/mnt/root"} {
		if err := os.Mkdir(d, 0o755); err != nil {
			return err
		}
	}
	if err := unix.Mount("overlay", "/mnt/root", "overlay", 0,
		"lowerdir=/,upperdir=/mnt/upper,workdir=/mnt/work"); err != nil {
		return fmt.Errorf("mount overlay: %w", err)
	}
	if err := os.MkdirAll("/mnt/root/oldroot", 0o700); err != nil {
		return err
	}
	if err := unix.PivotRoot("/mnt/root", "/mnt/root/oldroot"); err != nil {
		return fmt.Errorf("pivot_root: %w", err)
	}
	if err := os.Chdir("/"); err != nil {
		return err
	}
	// Hide the lower root. The overlay keeps its own reference to it.
	_ = unix.Unmount("/oldroot", unix.MNT_DETACH)
	_ = os.Remove("/oldroot")

	nsnd := uintptr(unix.MS_NOSUID | unix.MS_NODEV)
	steps := []struct {
		src, dst, typ string
		flags         uintptr
		data          string
	}{
		{"proc", "/proc", "proc", nsnd | unix.MS_NOEXEC, ""},
		{"sysfs", "/sys", "sysfs", nsnd | unix.MS_NOEXEC, ""},
		{"devtmpfs", "/dev", "devtmpfs", unix.MS_NOSUID, "mode=755"},
		{"devpts", "/dev/pts", "devpts", unix.MS_NOSUID | unix.MS_NOEXEC, "mode=620,ptmxmode=666"},
		{"tmpfs", "/dev/shm", "tmpfs", nsnd, "mode=1777,size=25%"},
		{"tmpfs", "/run", "tmpfs", nsnd, "mode=755,size=16m"},
		{"cgroup2", "/sys/fs/cgroup", "cgroup2", nsnd | unix.MS_NOEXEC, ""},
	}
	for _, s := range steps {
		if err := mount(s.src, s.dst, s.typ, s.flags, s.data); err != nil {
			return err
		}
	}
	_ = os.Symlink("/proc/self/fd", "/dev/fd")
	_ = os.Chmod("/tmp", 0o1777)
	for _, d := range []string{"/workspace", "/home/sandbox"} {
		_ = os.MkdirAll(d, 0o755)
		_ = os.Chown(d, sandboxUID, sandboxGID)
	}
	_ = unix.Sethostname([]byte("burrow"))
	_ = loopbackUp()

	// Delegate the controllers we use to the subtree that holds exec cgroups.
	_ = os.WriteFile("/sys/fs/cgroup/cgroup.subtree_control", []byte("+pids +memory"), 0o644)
	_ = os.Mkdir(cgroupRoot, 0o755)
	_ = os.WriteFile(cgroupRoot+"/cgroup.subtree_control", []byte("+pids +memory"), 0o644)
	// Leave headroom for the agent and the kernel so that a memory hog is
	// killed by the cgroup OOM killer instead of taking the agent with it.
	reserveKB := memKB / 8
	if reserveKB < 24*1024 {
		reserveKB = 24 * 1024
	}
	if memKB > reserveKB {
		_ = os.WriteFile(cgroupRoot+"/memory.max", []byte(strconv.FormatInt((memKB-reserveKB)*1024, 10)), 0o644)
	}
	return nil
}

func memTotalKB() int64 {
	var si unix.Sysinfo_t
	if err := unix.Sysinfo(&si); err != nil {
		return 128 * 1024
	}
	return int64(si.Totalram) * int64(si.Unit) / 1024
}

// cmdlineValue reads key=value from the kernel command line. /proc may not be
// mounted yet when this is first called, so it mounts a private copy.
func cmdlineValue(key string) string {
	b, err := os.ReadFile("/proc/cmdline")
	if err != nil {
		if unix.Mount("proc", "/proc", "proc", 0, "") != nil {
			return ""
		}
		b, _ = os.ReadFile("/proc/cmdline")
		_ = unix.Unmount("/proc", 0)
	}
	for _, f := range strings.Fields(string(b)) {
		if v, ok := strings.CutPrefix(f, key+"="); ok {
			return v
		}
	}
	return ""
}

func loopbackUp() error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	ifr, err := unix.NewIfreq("lo")
	if err != nil {
		return err
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return err
	}
	ifr.SetUint16(ifr.Uint16() | unix.IFF_UP)
	return unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, ifr)
}

// thaw repairs the two things a restored guest gets wrong: wall-clock time and
// kernel RNG state. Without the reseed, every child of a fork would produce the
// same "random" bytes.
func thaw(req *proto.ThawRequest) error {
	if req.UnixNanos > 0 {
		ts := unix.NsecToTimespec(req.UnixNanos)
		if err := unix.ClockSettime(unix.CLOCK_REALTIME, &ts); err != nil {
			return fmt.Errorf("clock_settime: %w", err)
		}
	}
	if len(req.Entropy) > 0 {
		if err := addEntropy(req.Entropy); err != nil {
			return fmt.Errorf("add entropy: %w", err)
		}
	}
	if req.Hostname != "" {
		_ = unix.Sethostname([]byte(req.Hostname))
	}
	return nil
}

func addEntropy(seed []byte) error {
	f, err := os.OpenFile("/dev/urandom", os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	// struct rand_pool_info { int entropy_count; int buf_size; __u32 buf[]; }
	n := len(seed) &^ 3
	if n == 0 {
		return nil
	}
	buf := make([]byte, 8+n)
	*(*int32)(unsafe.Pointer(&buf[0])) = int32(n * 8)
	*(*int32)(unsafe.Pointer(&buf[4])) = int32(n)
	copy(buf[8:], seed[:n])
	const rndAddEntropy = 0x40085203
	const rndReseedCRNG = 0x5207
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), rndAddEntropy, uintptr(unsafe.Pointer(&buf[0]))); e != 0 {
		return e
	}
	_, _, _ = syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), rndReseedCRNG, 0)
	return nil
}
