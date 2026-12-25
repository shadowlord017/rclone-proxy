package main

import (
	"syscall"
	"time"
)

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
	var zero T
	deadline := time.Now().Add(p.cfg.WakeTimeout)
	backoff := p.cfg.WakeRetryInterval
	if backoff <= 0 {
		backoff = 500 * time.Millisecond
	}
	started := time.Now()
	lastLog := time.Time{}
	fastFailures := 0
	const fastFailureThreshold = 2
	const fastFailureLimit = 800 * time.Millisecond

	for attempt := 1; ; attempt++ {
		if !p.isOnline() {
			return zero, syscall.ENETDOWN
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
			return zero, errno
		}

		// A fast EIO is not a disk spin-up (which manifests as a timeout).
		// It usually means rclone's SMB session is stale and must be restarted.
		if errno == syscall.EIO && attemptDur < fastFailureLimit &&
			p.cfg.BackingService != "" && p.probeOK.Load() && p.backingMounted.Load() {
			fastFailures++
			if fastFailures >= fastFailureThreshold {
				p.log.Printf("%s: fast EIO (%d in a row, last %s), treating as stale backing SMB session",
					opName, fastFailures, attemptDur.Round(time.Millisecond))
				fastFailures = 0
				if err := p.recoverBacking(); err != nil {
					p.log.Printf("%s: backing recovery failed: %v; returning EIO", opName, err)
					return zero, syscall.EIO
				}
				continue
			}
		} else {
			fastFailures = 0
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			p.log.Printf("%s: remote still slow after %s (%d attempts, last error %v); returning EIO",
				opName, p.cfg.WakeTimeout, attempt, errno)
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
