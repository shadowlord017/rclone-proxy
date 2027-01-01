package main

import (
	"context"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type proxyFile struct {
	p        *Proxy
	rel      string
	f        *os.File
	writable bool
	offline  bool
	complete bool
	size     int64
	ranges   []CacheRange

	relMu    sync.Mutex
	released bool
}

func pread(fd int, buf []byte, off int64) (int, syscall.Errno) {
	for {
		n, err := unix.Pread(fd, buf, off)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return n, errnoOf(err)
		}
		return n, 0
	}
}

func pwrite(fd int, buf []byte, off int64) (int, syscall.Errno) {
	for {
		n, err := unix.Pwrite(fd, buf, off)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return n, errnoOf(err)
		}
		return n, 0
	}
}

func (f *proxyFile) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if f.f == nil {
		return nil, syscall.EBADF
	}
	fd := int(f.f.Fd())
	if f.offline {
		if off >= f.size {
			return fuse.ReadResultData(dest[:0]), 0
		}
		want := int64(len(dest))
		if f.size > 0 && off+want > f.size {
			want = f.size - off
		}
		if !f.complete {
			// Find the cached range containing off.
			var end int64 = -1
			for _, r := range f.ranges {
				if off >= r.Pos && off < r.Pos+r.Size {
					end = r.Pos + r.Size
					break
				}
			}
			if end < 0 {
				return nil, syscall.EIO
			}
			if off+want > end {
				want = end - off
			}
		}
		if want <= 0 {
			return fuse.ReadResultData(dest[:0]), 0
		}
		n, errno := pread(fd, dest[:want], off)
		if errno != 0 {
			return nil, errno
		}
		return fuse.ReadResultData(dest[:n]), 0
	}
	n, errno := retryOnline(f.p, "read "+f.rel, func() (int, syscall.Errno) {
		done := f.p.beginRemote()
		defer done()
		return pread(fd, dest, off)
	})
	if errno != 0 {
		return nil, errno
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (f *proxyFile) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if f.offline || !f.writable {
		return 0, syscall.EROFS
	}
	if f.f == nil {
		return 0, syscall.EBADF
	}
	n, errno := retryOnline(f.p, "write "+f.rel, func() (int, syscall.Errno) {
		done := f.p.beginRemote()
		defer done()
		return pwrite(int(f.f.Fd()), data, off)
	})
	if errno != 0 {
		return uint32(n), errno
	}
	f.p.triggerScan()
	return uint32(n), 0
}

func (f *proxyFile) Flush(ctx context.Context) syscall.Errno {
	return 0
}

func (f *proxyFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	if f.offline {
		return 0
	}
	if f.f == nil {
		return syscall.EBADF
	}
	return retryVoid(f.p, "fsync "+f.rel, func() syscall.Errno {
		done := f.p.beginRemote()
		defer done()
		return errnoOf(f.f.Sync())
	})
}

func (f *proxyFile) Release(ctx context.Context) syscall.Errno {
	f.relMu.Lock()
	if f.released {
		f.relMu.Unlock()
		return 0
	}
	f.released = true
	if f.writable {
		f.p.openWritable.Add(-1)
	}
	f.relMu.Unlock()
	if f.f != nil {
		_ = f.f.Close()
		f.f = nil
	}
	if !f.offline {
		pinned := f.p.isPinned(f.rel)
		if pinned && f.p.isOnline() {
			f.p.refreshPinIfPinned(f.rel)
		}
		// Read-only closes are common during application scans. The periodic
		// scan picks up cache metadata changes without rescanning on every
		// file close.
		if f.writable || pinned {
			f.p.triggerScan()
		}
	}
	return 0
}

func (f *proxyFile) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	if f.f == nil {
		return syscall.EBADF
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.f.Fd()), &st); err != nil {
		return errnoOf(err)
	}
	e := f.p.entryFromStat(f.rel, &st)
	e.IsDir = false
	e.Mode = syscall.S_IFREG | 0644
	if f.offline && f.size >= 0 {
		e.Size = f.size
	}
	f.p.fillAttrOut(out, f.rel, e)
	return 0
}

func (f *proxyFile) Setattr(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if f.offline {
		return syscall.EROFS
	}
	if f.f == nil {
		return syscall.EBADF
	}
	fd := int(f.f.Fd())
	done := f.p.beginRemote()
	defer done()
	if m, ok := in.GetMode(); ok {
		if err := unix.Fchmod(fd, m); err != nil {
			return errnoOf(err)
		}
	}
	uid, uok := in.GetUID()
	gid, gok := in.GetGID()
	if uok || gok {
		suid, sgid := -1, -1
		if uok {
			suid = int(uid)
		}
		if gok {
			sgid = int(gid)
		}
		if err := unix.Fchown(fd, suid, sgid); err != nil {
			return errnoOf(err)
		}
	}
	if sz, ok := in.GetSize(); ok {
		if err := unix.Ftruncate(fd, int64(sz)); err != nil {
			return errnoOf(err)
		}
	}
	mtime, mok := in.GetMTime()
	atime, aok := in.GetATime()
	if mok || aok {
		now := time.Now()
		a := now
		m := now
		if aok {
			a = atime
		}
		if mok {
			m = mtime
		}
		ts := []unix.Timespec{
			unix.NsecToTimespec(a.UnixNano()),
			unix.NsecToTimespec(m.UnixNano()),
		}
		if err := unix.UtimesNanoAt(fd, "", ts, unix.AT_EMPTY_PATH); err != nil {
			// fallback to futimes (microsecond precision)
			if err2 := unix.Futimes(fd, []unix.Timeval{
				unix.NsecToTimeval(a.UnixNano()),
				unix.NsecToTimeval(m.UnixNano()),
			}); err2 != nil {
				return errnoOf(err)
			}
		}
	}
	f.p.triggerScan()
	return f.Getattr(ctx, out)
}
