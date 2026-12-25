package main

import (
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
		if attempts < 3 {
			return 0, syscall.EIO
		}
		return 7, 0
	})
	if errno != 0 || val != 7 || recovered != 1 {
		t.Fatalf("got val=%d errno=%v attempts=%d recovered=%d", val, errno, attempts, recovered)
	}
}

func TestRetryOnlineStopsAfterFailedRecovery(t *testing.T) {
	p := testProxy(time.Second)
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
	if errno != syscall.EIO || recovered != 1 || attempts != 2 {
		t.Fatalf("got errno=%v attempts=%d recovered=%d", errno, attempts, recovered)
	}
}
