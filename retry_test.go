package main

import (
	"context"
	"errors"
	"io"
	"log"
	"syscall"
	"testing"
	"time"
)

func testProxy(wakeTimeout time.Duration) *Proxy {
	p := &Proxy{
		cfg: Config{
			WakeTimeout:       wakeTimeout,
			WakeRetryInterval: 10 * time.Millisecond,
			FastEIOGrace:      10 * time.Second,
			RecoverTimeout:    time.Second,
		},
		log:    log.New(io.Discard, "", 0),
		stopCh: make(chan struct{}),
	}
	p.online.Store(true)
	return p
}

func TestRetryOnlineSucceedsAfterTimeout(t *testing.T) {
	p := testProxy(time.Second)
	attempts := 0
	val, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		if attempts < 3 {
			return 0, syscall.EIO
		}
		return 42, 0
	})
	if errno != 0 || val != 42 || attempts != 3 {
		t.Fatalf("got val=%d errno=%v attempts=%d", val, errno, attempts)
	}
}

func TestRetryOnlineDoesNotRetryDefinitiveError(t *testing.T) {
	p := testProxy(time.Second)
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, syscall.ENOENT
	})
	if errno != syscall.ENOENT || attempts != 1 {
		t.Fatalf("got errno=%v attempts=%d", errno, attempts)
	}
}

func TestRetryOnlineReturnsEIOAfterBudget(t *testing.T) {
	p := testProxy(80 * time.Millisecond)
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, syscall.EIO
	})
	if errno != syscall.EIO || attempts < 2 {
		t.Fatalf("got errno=%v attempts=%d", errno, attempts)
	}
}

func TestRetryOnlineStopsWhenOffline(t *testing.T) {
	p := testProxy(time.Second)
	p.forcedOffline.Store(true)
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		p.online.Store(false)
		return 0, syscall.EIO
	})
	if errno != syscall.EIO || attempts != 1 {
		t.Fatalf("got errno=%v attempts=%d", errno, attempts)
	}
}

func TestRetryOnlineRecoversWedgedBacking(t *testing.T) {
	p := testProxy(time.Second)
	p.cfg.FastEIOGrace = 20 * time.Millisecond
	p.cfg.BackingService = "rclone-test.service"
	p.probeOK.Store(true)
	p.backingMounted.Store(true)
	recovered := 0
	p.recoverHook = func() error {
		recovered++
		return nil
	}
	attempts := 0
	val, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		if recovered == 0 {
			return 0, syscall.EIO
		}
		return 7, 0
	})
	if errno != 0 || val != 7 || recovered != 1 {
		t.Fatalf("got val=%d errno=%v attempts=%d recovered=%d", val, errno, attempts, recovered)
	}
}

func TestRetryOnlineWaitsBeforeRecovering(t *testing.T) {
	p := testProxy(500 * time.Millisecond)
	p.cfg.FastEIOGrace = 60 * time.Millisecond
	p.cfg.BackingService = "rclone-test.service"
	p.probeOK.Store(true)
	p.backingMounted.Store(true)
	recovered := 0
	p.recoverHook = func() error {
		recovered++
		return nil
	}
	attempts := 0
	start := time.Now()
	val, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		if recovered == 0 {
			return 0, syscall.EIO
		}
		return 42, 0
	})
	elapsed := time.Since(start)
	if errno != 0 || val != 42 || recovered != 1 || attempts < 2 {
		t.Fatalf("got val=%d errno=%v attempts=%d recovered=%d", val, errno, attempts, recovered)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("recovered too early: %s", elapsed)
	}
}

func TestRetryOnlineKeepsRetryingAfterFailedRecovery(t *testing.T) {
	p := testProxy(150 * time.Millisecond)
	p.cfg.FastEIOGrace = 15 * time.Millisecond
	p.cfg.BackingService = "rclone-test.service"
	p.probeOK.Store(true)
	p.backingMounted.Store(true)
	recovered := 0
	p.recoverHook = func() error {
		recovered++
		return errors.New("restart failed")
	}
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, syscall.EIO
	})
	if errno != syscall.EIO || recovered < 1 || attempts < 3 {
		t.Fatalf("got errno=%v attempts=%d recovered=%d", errno, attempts, recovered)
	}
}

func TestRetryOnlineNoRecoverDoesNotRestartBacking(t *testing.T) {
	p := testProxy(80 * time.Millisecond)
	p.cfg.FastEIOGrace = 10 * time.Millisecond
	p.cfg.BackingService = "rclone-test.service"
	p.probeOK.Store(true)
	p.backingMounted.Store(true)
	recovered := 0
	p.recoverHook = func() error {
		recovered++
		return nil
	}
	attempts := 0
	_, errno := retryOnlineNoRecover(p, "rename", func() (int, syscall.Errno) {
		attempts++
		return 0, syscall.EIO
	})
	if errno != syscall.EIO || recovered != 0 || attempts < 2 {
		t.Fatalf("got errno=%v attempts=%d recovered=%d", errno, attempts, recovered)
	}
}

func TestRetryOnlineDoesNotRecoverWithOpenWritableHandles(t *testing.T) {
	p := testProxy(90 * time.Millisecond)
	p.cfg.FastEIOGrace = 10 * time.Millisecond
	p.cfg.BackingService = "rclone-test.service"
	p.probeOK.Store(true)
	p.backingMounted.Store(true)
	p.openWritable.Store(1)
	recovered := 0
	p.recoverHook = func() error {
		recovered++
		return nil
	}
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, syscall.EIO
	})
	if errno != syscall.EIO || recovered != 0 || attempts < 2 {
		t.Fatalf("got errno=%v attempts=%d recovered=%d", errno, attempts, recovered)
	}
}

func TestRetryOnlineWaitsForBackingRestart(t *testing.T) {
	p := testProxy(500 * time.Millisecond)
	p.online.Store(false)
	p.backingMounted.Store(false)
	p.probeOK.Store(true)
	go func() {
		time.Sleep(30 * time.Millisecond)
		p.backingMounted.Store(true)
		p.updateOnline()
	}()
	attempts := 0
	start := time.Now()
	val, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 9, 0
	})
	elapsed := time.Since(start)
	if errno != 0 || val != 9 || attempts != 1 {
		t.Fatalf("got val=%d errno=%v attempts=%d", val, errno, attempts)
	}
	if elapsed < 20*time.Millisecond {
		t.Fatalf("did not wait for backing restart: %s", elapsed)
	}
}

func TestRetryOnlineTimeoutWaitingForBacking(t *testing.T) {
	p := testProxy(60 * time.Millisecond)
	p.online.Store(false)
	p.backingMounted.Store(false)
	p.probeOK.Store(true)
	attempts := 0
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, 0
	})
	if errno != syscall.ENETDOWN || attempts != 0 {
		t.Fatalf("got errno=%v attempts=%d", errno, attempts)
	}
}

func TestRetryOnlineHardOfflineReturnsImmediately(t *testing.T) {
	p := testProxy(time.Second)
	p.online.Store(false)
	p.probeDown.Store(true)
	attempts := 0
	start := time.Now()
	_, errno := retryOnline(p, "test", func() (int, syscall.Errno) {
		attempts++
		return 0, 0
	})
	if errno != syscall.ENETDOWN || attempts != 0 {
		t.Fatalf("got errno=%v attempts=%d", errno, attempts)
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("hard offline should return immediately, took %s", time.Since(start))
	}
}

func TestProxyFileReleaseDecrementsWritableHandles(t *testing.T) {
	p := testProxy(time.Second)
	p.cfg.PinDir = t.TempDir()
	p.openWritable.Store(2)
	f := &proxyFile{p: p, rel: "x", writable: true}
	if errno := f.Release(context.Background()); errno != 0 {
		t.Fatalf("release: %v", errno)
	}
	if got := p.openWritable.Load(); got != 1 {
		t.Fatalf("openWritable=%d, want 1", got)
	}
	if errno := f.Release(context.Background()); errno != 0 {
		t.Fatalf("second release: %v", errno)
	}
	if got := p.openWritable.Load(); got != 1 {
		t.Fatalf("second release changed openWritable=%d", got)
	}
	ro := &proxyFile{p: p, rel: "y"}
	_ = ro.Release(context.Background())
	if got := p.openWritable.Load(); got != 1 {
		t.Fatalf("read-only release changed openWritable=%d", got)
	}
}

func TestPrepareMutationWaitsForBackingRestart(t *testing.T) {
	p := testProxy(time.Second)
	p.online.Store(false)
	p.backingMounted.Store(false)
	p.probeOK.Store(true)
	go func() {
		time.Sleep(30 * time.Millisecond)
		p.backingMounted.Store(true)
		p.updateOnline()
	}()
	start := time.Now()
	errno := p.prepareMutation()
	if errno != 0 {
		t.Fatalf("got errno=%v", errno)
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatalf("did not wait for backing restart: %s", time.Since(start))
	}
}

func TestPrepareMutationHardOfflineReturnsEROFS(t *testing.T) {
	p := testProxy(time.Second)
	p.online.Store(false)
	p.forcedOffline.Store(true)
	start := time.Now()
	if errno := p.prepareMutation(); errno != syscall.EROFS {
		t.Fatalf("got errno=%v", errno)
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("forced offline should return immediately, took %s", time.Since(start))
	}

	p2 := testProxy(time.Second)
	p2.online.Store(false)
	p2.probeDown.Store(true)
	if errno := p2.prepareMutation(); errno != syscall.EROFS {
		t.Fatalf("probing down: got errno=%v", errno)
	}
}
