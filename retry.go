package main

import (
	"syscall"
	"time"
)

const fastFailureLimit = 800 * time.Millisecond

func isRetryableErrno(errno syscall.Errno) bool {
	switch errno {
	case syscall.ENOENT, syscall.ENOTDIR, syscall.EACCES, syscall.EPERM,
		syscall.EISDIR, syscall.EEXIST, syscall.EINVAL, syscall.ENAMETOOLONG,
		syscall.ENOSPC, syscall.EDQUOT, syscall.EROFS:
		return false
	default:
		return true
	}
}

// retryOnline retries a remote operation while the proxy remains online.
// It is used so that a disk spin-up on the NAS (which can take tens of
// seconds) looks like a wait to the caller instead of an empty directory or
// an offline fallback. Each individual attempt is still bounded by rclone's
// short SMB timeout, which keeps suspend safe: when forced offline is set by
// logind, the retry loop stops before the next attempt.
func retryOnline[T any](p *Proxy, opName string, op func() (T, syscall.Errno)) (T, syscall.Errno) {
	return retryOnlineOp(p, opName, true, op)
}

// retryOnlineNoRecover is like retryOnline but never restarts the backing
// service. It is used for mutations such as rename/unlink that can fail with a
// transient SMB sharing violation while a file is still open; restarting the
// backing rclone would invalidate open handles and cancel uploads instead of
// helping the operation succeed.
func retryOnlineNoRecover[T any](p *Proxy, opName string, op func() (T, syscall.Errno)) (T, syscall.Errno) {
	return retryOnlineOp(p, opName, false, op)
}

func retryOnlineOp[T any](p *Proxy, opName string, allowRecovery bool, op func() (T, syscall.Errno)) (T, syscall.Errno) {
	var zero T
	wakeTimeout := p.wakeTimeout()
	deadline := time.Now().Add(wakeTimeout)
	backoff := p.cfg.WakeRetryInterval
	if backoff <= 0 {
		backoff = 500 * time.Millisecond
	}
	grace := p.cfg.FastEIOGrace
	if grace <= 0 {
		grace = 10 * time.Second
	}
	started := time.Now()
	lastLog := time.Time{}
	var fastEIOStart time.Time
	fastEIOBlockedLogged := false

	for attempt := 1; ; attempt++ {
		if !p.isOnline() {
			if !p.waitingForBacking() {
				return zero, syscall.ENETDOWN
			}
			if !p.waitForOnline(deadline) {
				return zero, syscall.ENETDOWN
			}
		}
		attemptStart := time.Now()
		p.waking.Add(1)
		v, errno := op()
		p.waking.Add(-1)
		attemptDur := time.Since(attemptStart)
		if errno == 0 {
			if attempt > 1 {
				p.log.Printf("%s: succeeded after %d attempt(s) in %s (NAS/HDD ready)",
					opName, attempt, time.Since(started).Round(time.Millisecond))
			}
			return v, 0
		}
		if !isRetryableErrno(errno) {
			return zero, errno
		}
		if !p.isOnline() {
			if p.waitingForBacking() {
				continue
			}
			return zero, errno
		}

		// A fast EIO is not a disk spin-up (which manifests as a timeout).
		// It can mean rclone's SMB session is stale, but it is also the errno
		// rclone returns for an SMB sharing violation when a file is renamed
		// while still open/uploading. Wait for a grace period before treating
		// it as a wedged session, and never restart the backing service while
		// writable handles are open (a restart would invalidate those handles).
		eligibleFastEIO := allowRecovery && errno == syscall.EIO && attemptDur < fastFailureLimit &&
			p.cfg.BackingService != "" && p.probeOK.Load() && p.backingMounted.Load()
		if eligibleFastEIO {
			if fastEIOStart.IsZero() {
				fastEIOStart = attemptStart
			}
			if time.Since(fastEIOStart) >= grace {
				if n := p.openWritable.Load(); n > 0 {
					if !fastEIOBlockedLogged {
						p.log.Printf("%s: fast EIO for %s but %d writable file handle(s) are open; not restarting backing",
							opName, time.Since(fastEIOStart).Round(time.Second), n)
						fastEIOBlockedLogged = true
					}
				} else {
					p.log.Printf("%s: fast EIO persisted for %s, treating as stale backing SMB session",
						opName, time.Since(fastEIOStart).Round(time.Second))
					fastEIOStart = time.Time{}
					fastEIOBlockedLogged = false
					if err := p.recoverBacking(); err != nil && err != errRecoveryCooldown {
						p.log.Printf("%s: backing recovery failed: %v; will keep retrying", opName, err)
					}
					continue
				}
			}
		} else {
			fastEIOStart = time.Time{}
			fastEIOBlockedLogged = false
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			p.log.Printf("%s: remote still slow after %s (%d attempts, last error %v); returning EIO",
				opName, wakeTimeout, attempt, errno)
			return zero, syscall.EIO
		}
		if time.Since(lastLog) >= 5*time.Second {
			p.log.Printf("%s: waiting for NAS/HDD (attempt %d, last error %v, up to %s)",
				opName, attempt, errno, remaining.Round(time.Second))
			lastLog = time.Now()
		}
		sleep := backoff
		if sleep > remaining {
			sleep = remaining
		}
		select {
		case <-p.stopCh:
			return zero, errno
		case <-time.After(sleep):
		}
		if backoff < 2*time.Second {
			backoff *= 2
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		}
	}
}

func retryVoid(p *Proxy, opName string, op func() syscall.Errno) syscall.Errno {
	_, errno := retryOnline(p, opName, func() (struct{}, syscall.Errno) {
		return struct{}{}, op()
	})
	return errno
}

func retryVoidNoRecover(p *Proxy, opName string, op func() syscall.Errno) syscall.Errno {
	_, errno := retryOnlineNoRecover(p, opName, func() (struct{}, syscall.Errno) {
		return struct{}{}, op()
	})
	return errno
}
