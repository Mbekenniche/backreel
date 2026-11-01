package csidriver

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// An agent is the backreel-agent process that serves the ublk disk of a volume. When the
// process dies, the kernel keeps the disk and holds its I/O, and a new process is started
// that takes the disk over. The agents die with the plugin, killed with its container:
// the plugin that comes next takes their disks over.
type agent struct {
	volume string
	bin    string
	args   []string
	// ready is the file the agent writes the id of its disk to once the disk is served.
	ready string

	mu      sync.Mutex
	disk    int // the ublk device id, -1 until served
	proc    *os.Process
	stopped bool
	served  chan struct{} // closed once the disk is served
	done    chan struct{} // closed once no process runs, nor will
	err     error         // why, when not stopped
}

func newAgent(bin, volume string, p paths, disk int) *agent {
	backing, journal, ready := p.device(), p.journal(), p.ready()
	a := &agent{
		volume: volume,
		bin:    bin,
		// Snapshots are left to the wrapped driver: replays start from its keyframes, and
		// the shipper empties the journal's directory.
		args: []string{"--backing", backing, "--journal-dir", journal, "--no-snapshots",
			"--ready-file", ready, "--control-socket", p.control()},
		ready:  ready,
		disk:   disk,
		served: make(chan struct{}),
		done:   make(chan struct{}),
	}
	if disk >= 0 {
		close(a.served)
	}
	return a
}

// startAgent starts an agent that serves a new disk over the block device of the volume.
func startAgent(bin, volume string, p paths) *agent {
	a := newAgent(bin, volume, p, -1)
	go a.run(false)
	return a
}

// takeOverAgent starts an agent that takes over the disk of one that died.
func takeOverAgent(bin, volume string, p paths, disk int) *agent {
	a := newAgent(bin, volume, p, disk)
	go a.run(true)
	return a
}

// run runs the agent, and runs it again to take the disk over each time it dies, until
// it is stopped or its disk is gone.
func (a *agent) run(takeOver bool) {
	defer close(a.done)
	// The disk is frozen until taken over: the first time, at once.
	var pause time.Duration
	for {
		started := time.Now()
		err := a.serve(takeOver)
		a.mu.Lock()
		stopped, disk := a.stopped, a.disk
		a.mu.Unlock()
		if stopped {
			if disk >= 0 && diskExists(disk) {
				slog.Warn("disk left behind", "volume", a.volume, "disk", disk)
			}
			return
		}
		if disk < 0 || !diskExists(disk) {
			a.err = fmt.Errorf("the agent exited, its disk is gone: %v", err)
			slog.Error("agent exited", "volume", a.volume, "disk", disk, "err", err)
			return
		}
		slog.Warn("agent died, taking its disk over", "volume", a.volume, "disk", disk, "err", err)
		// An agent that keeps dying is started again less and less often.
		if time.Since(started) > time.Minute {
			pause = 0
		}
		time.Sleep(pause)
		pause = min(max(2*pause, 100*time.Millisecond), 30*time.Second)
		takeOver = true
	}
}

// serve runs one process until it exits, and notes its disk once served.
func (a *agent) serve(takeOver bool) error {
	args := slices.Clone(a.args)
	if takeOver {
		args = append(args, "--recover", "--id", strconv.Itoa(a.disk))
	}
	if err := os.Remove(a.ready); err != nil && !os.IsNotExist(err) {
		return err
	}
	cmd := exec.Command(a.bin, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	// Out of the plugin's process group: a Ctrl-C meant for the plugin must not reach the
	// agents, which would remove their disks.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return nil
	}
	if err := cmd.Start(); err != nil {
		a.mu.Unlock()
		return err
	}
	a.proc = cmd.Process
	a.mu.Unlock()
	slog.Info("agent started", "volume", a.volume, "pid", cmd.Process.Pid, "take over", takeOver)

	start := time.Now()
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-exited:
			a.mu.Lock()
			a.proc = nil
			a.mu.Unlock()
			return err
		case <-tick.C:
			b, err := os.ReadFile(a.ready)
			if err != nil {
				continue
			}
			disk, err := strconv.Atoi(strings.TrimSpace(string(b)))
			if err != nil {
				continue
			}
			tick.Stop()
			a.mu.Lock()
			a.disk = disk
			select {
			case <-a.served:
			default:
				close(a.served)
			}
			a.mu.Unlock()
			slog.Info("disk served", "volume", a.volume, "disk", disk, "took", time.Since(start))
		}
	}
}

// waitServed waits until the disk is served, and returns its id.
func (a *agent) waitServed(ctx context.Context) (int, error) {
	select {
	case <-a.served:
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.disk, nil
	case <-a.done:
		return -1, a.err
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

// gone tells whether no process runs, nor will.
func (a *agent) gone() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

// stop has the agent stop cleanly, which removes its disk, and waits until it has.
func (a *agent) stop(ctx context.Context) error {
	a.mu.Lock()
	a.stopped = true
	if a.proc != nil {
		_ = a.proc.Signal(syscall.SIGTERM)
	}
	a.mu.Unlock()
	select {
	case <-a.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ublkControl is the device the agents add their disks through, there once the kernel
// has ublk_drv.
const ublkControl = "/dev/ublk-control"

// loadUblk loads ublk_drv when the node has not: nothing is served without it. The
// module ships with the kernel, on Ubuntu in linux-modules-extra.
func loadUblk() error {
	if _, err := os.Stat(ublkControl); err == nil {
		return nil
	}
	if out, err := exec.Command("modprobe", "ublk_drv").CombinedOutput(); err != nil {
		if msg := strings.TrimSpace(string(out)); msg != "" {
			err = fmt.Errorf("%w: %s", err, msg)
		}
		return fmt.Errorf("load ublk_drv, which comes with the kernel (on Ubuntu, linux-modules-extra-%s): %w", kernelRelease(), err)
	}
	// The device appears once the module is loaded; a little later through udev.
	for range 50 {
		if _, err := os.Stat(ublkControl); err == nil {
			slog.Info("ublk_drv loaded")
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("ublk_drv loaded, and still no %s", ublkControl)
}

func kernelRelease() string {
	b, _ := os.ReadFile("/proc/sys/kernel/osrelease")
	return strings.TrimSpace(string(b))
}

// diskExists tells whether ublk device id is there, served or held by the kernel.
func diskExists(id int) bool {
	_, err := os.Stat(fmt.Sprintf("/sys/class/ublk-char/ublkc%d", id))
	return err == nil
}

// blockDevice is the block device of ublk device id.
func blockDevice(id int) string {
	return fmt.Sprintf("/dev/ublkb%d", id)
}
