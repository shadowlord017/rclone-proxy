package main

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

var errRecoveryCooldown = errors.New("backing recovery was attempted less than 10s ago")

// recoverBacking restarts the backing rclone service after a sustained fast
// EIO streak, which usually means the SMB session inside the long-running
// rclone process is stale rather than the NAS disks spinning up. It is
// single-flight and rate-limited so a burst of FUSE requests causes at most
// one restart. The wait for the backing mount uses the full recovery budget
// because the backing unit may spend tens of seconds in ExecStartPre waiting
// for the NAS.
func (p *Proxy) recoverBacking() error {
	if p.recoverHook != nil {
		return p.recoverHook()
	}
	service := p.cfg.BackingService
	if service == "" {
		return fmt.Errorf("backing service is not configured")
	}

	p.recoverMu.Lock()
	if p.recoverInProgress {
		ch := p.recoverDone
		p.recoverMu.Unlock()
		<-ch
		p.recoverMu.Lock()
		err := p.recoverLastErr
		p.recoverMu.Unlock()
		return err
	}
	if time.Since(p.lastRecover) < 10*time.Second {
		p.recoverMu.Unlock()
		return errRecoveryCooldown
	}
	p.recoverInProgress = true
	p.recoverDone = make(chan struct{})
	p.recoverMu.Unlock()

	timeout := p.cfg.RecoverTimeout
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	start := time.Now()

	p.recovering.Store(true)
	p.updateOnline()
	p.log.Printf("backing rclone looks unhealthy (fast EIO); restarting %s", service)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemctl", "--user", "restart", service)
	out, err := cmd.CombinedOutput()
	if err != nil {
		p.log.Printf("restart %s failed: %v: %s", service, err, strings.TrimSpace(string(out)))
	} else {
		deadline := start.Add(timeout)
		for !p.backingIsMounted() && time.Now().Before(deadline) {
			time.Sleep(150 * time.Millisecond)
		}
		if !p.backingIsMounted() {
			err = fmt.Errorf("backing mount %s did not reappear after restart within %s", p.cfg.Backing, timeout)
			p.log.Printf("%v", err)
		} else {
			p.log.Printf("backing %s restarted successfully in %s", service, time.Since(start).Round(time.Millisecond))
		}
	}

	p.backingMounted.Store(p.backingIsMounted())
	p.recovering.Store(false)
	p.updateOnline()

	p.recoverMu.Lock()
	p.lastRecover = time.Now()
	p.recoverLastErr = err
	p.recoverInProgress = false
	close(p.recoverDone)
	p.recoverMu.Unlock()
	return err
}

// abortBackingForSleep restarts the backing rclone service when a FUSE
// operation is still in flight right before system suspend. Killing the
// rclone process aborts the backing FUSE request, allowing the proxy's
// handler to return and the kernel freezer to succeed. The public proxy
// mount stays mounted and serves offline data during sleep.
func (p *Proxy) abortBackingForSleep() {
	service := p.cfg.BackingService
	if service == "" {
		return
	}
	p.log.Printf("active remote operation before sleep; aborting backing %s to unblock FUSE", service)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// --no-block returns immediately; the old rclone process is stopped and
	// the new one starts in the background (it may wait for HDD spin-up in
	// ExecStartPre after resume). We only need the old FUSE connection gone.
	cmd := exec.CommandContext(ctx, "systemctl", "--user", "restart", "--no-block", service)
	out, err := cmd.CombinedOutput()
	if err != nil {
		p.log.Printf("abort/restart %s before sleep failed: %v: %s", service, err, strings.TrimSpace(string(out)))
		return
	}
	p.recoverMu.Lock()
	p.lastRecover = time.Now()
	p.recoverMu.Unlock()
	p.log.Printf("backing %s restart queued before sleep", service)
}
