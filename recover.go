package main

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// recoverBacking restarts the backing rclone service after a fast EIO storm,
// which usually means the SMB session inside the long-running rclone process
// is stale rather than the NAS disks spinning up. It is single-flight and
// rate-limited so a burst of FUSE requests causes at most one restart.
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
		return fmt.Errorf("backing recovery was attempted less than 10s ago")
	}
	p.recoverInProgress = true
	p.recoverDone = make(chan struct{})
	p.recoverMu.Unlock()

	p.log.Printf("backing rclone looks unhealthy (fast EIO); restarting %s", service)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemctl", "--user", "restart", service)
	out, err := cmd.CombinedOutput()
	if err != nil {
		p.log.Printf("restart %s failed: %v: %s", service, err, strings.TrimSpace(string(out)))
	} else {
		deadline := time.Now().Add(12 * time.Second)
		for !isMountpoint(p.cfg.Backing) && time.Now().Before(deadline) {
			time.Sleep(150 * time.Millisecond)
		}
		if !isMountpoint(p.cfg.Backing) {
			err = fmt.Errorf("backing mount %s did not reappear after restart", p.cfg.Backing)
			p.log.Printf("%v", err)
		} else {
			p.log.Printf("backing %s restarted successfully", service)
		}
	}

	p.backingMounted.Store(isMountpoint(p.cfg.Backing))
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
