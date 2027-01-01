package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type Node struct {
	fs.Inode
	p *Proxy
}

func (n *Node) relPath() string {
	return n.Path(n.Root())
}

func (p *Proxy) fillAttr(attr *fuse.Attr, rel string, e Entry) {
	mode := e.Mode
	if mode == 0 {
		if e.IsDir {
			mode = syscall.S_IFDIR | 0755
		} else {
			mode = syscall.S_IFREG | 0644
		}
	}
	attr.Ino = hashPath(rel)
	attr.Size = uint64(max64(e.Size, 0))
	attr.Blocks = (attr.Size + 511) / 512
	if attr.Blocks == 0 && attr.Size > 0 {
		attr.Blocks = 1
	}
	mt := e.ModTime
	if mt.IsZero() {
		mt = time.Unix(0, 0)
	}
	attr.Atime = uint64(mt.Unix())
	attr.Atimensec = uint32(mt.Nanosecond())
	attr.Mtime = uint64(mt.Unix())
	attr.Mtimensec = uint32(mt.Nanosecond())
	attr.Ctime = uint64(mt.Unix())
	attr.Ctimensec = uint32(mt.Nanosecond())
	attr.Mode = mode
	attr.Nlink = 1
	if e.IsDir {
		attr.Nlink = 2
	}
	attr.Uid = uint32(p.cfg.UID)
	attr.Gid = uint32(p.cfg.GID)
	attr.Blksize = 4096
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (p *Proxy) fillAttrOut(out *fuse.AttrOut, rel string, e Entry) {
	p.fillAttr(&out.Attr, rel, e)
}

func (p *Proxy) fillEntryOut(out *fuse.EntryOut, rel string, e Entry) {
	p.fillAttr(&out.Attr, rel, e)
}

func (p *Proxy) stableAttr(e Entry) fs.StableAttr {
	mode := e.Mode
	if mode == 0 {
		if e.IsDir {
			mode = syscall.S_IFDIR | 0755
		} else {
			mode = syscall.S_IFREG | 0644
		}
	}
	return fs.StableAttr{Mode: mode, Ino: hashPath(e.Rel)}
}

func errnoOf(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	if os.IsNotExist(err) {
		return syscall.ENOENT
	}
	if os.IsPermission(err) {
		return syscall.EACCES
	}
	return syscall.EIO
}

func (p *Proxy) lookupEntry(rel string) (Entry, syscall.Errno) {
	if rel == "" {
		if e, ok := p.offlineEntry(""); ok {
			return e, 0
		}
		return Entry{Rel: "", IsDir: true, Mode: syscall.S_IFDIR | 0755}, 0
	}
	p.waitForBackingRecovery()
	if p.isOnline() {
		e, errno := retryOnline(p, "lookup "+rel, func() (Entry, syscall.Errno) {
			done := p.beginRemote()
			var st syscall.Stat_t
			err := syscall.Lstat(p.backingPath(rel), &st)
			done()
			if err != nil {
				return Entry{}, errnoOf(err)
			}
			out := p.entryFromStat(rel, &st)
			if out.IsDir {
				p.recordVisitedDir(rel, out.Mode, out.ModTime)
			}
			return out, 0
		})
		if errno == 0 {
			return e, 0
		}
		if p.isOnline() {
			// The server is reachable, but did not answer within the wake
			// budget. Never silently replace it with a partial offline view.
			return Entry{}, errno
		}
		// Fall through to offline only after offline/forcedOffline is confirmed.
	}
	if e, ok := p.offlineEntry(rel); ok {
		return e, 0
	}
	return Entry{}, syscall.ENOENT
}

func (n *Node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	rel := joinRel(n.relPath(), name)
	e, errno := n.p.lookupEntry(rel)
	if errno != 0 {
		return nil, errno
	}
	n.p.fillEntryOut(out, rel, e)
	child := &Node{p: n.p}
	return n.NewInode(ctx, child, n.p.stableAttr(e)), 0
}

func (n *Node) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if pf, ok := f.(*proxyFile); ok && pf != nil {
		return pf.Getattr(ctx, out)
	}
	rel := n.relPath()
	e, errno := n.p.lookupEntry(rel)
	if errno != 0 {
		return errno
	}
	n.p.fillAttrOut(out, rel, e)
	return 0
}

func (n *Node) Access(ctx context.Context, mask uint32) syscall.Errno {
	return 0
}

func (n *Node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	n.p.fillStatfs(out)
	return 0
}

func (n *Node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	entries, errno := n.p.readDir(n.relPath())
	if errno != 0 {
		return nil, errno
	}
	return fs.NewListDirStream(entries), 0
}

func (p *Proxy) readDir(rel string) ([]fuse.DirEntry, syscall.Errno) {
	p.waitForBackingRecovery()
	if p.isOnline() {
		out, errno := retryOnline(p, "readdir "+rel, func() ([]fuse.DirEntry, syscall.Errno) {
			done := p.beginRemote()
			des, err := os.ReadDir(p.backingPath(rel))
			done()
			if err != nil {
				return nil, errnoOf(err)
			}
			res := make([]fuse.DirEntry, 0, len(des))
			var dirs []string
			for _, de := range des {
				childRel := joinRel(rel, de.Name())
				mode := uint32(syscall.S_IFREG)
				if de.IsDir() {
					mode = syscall.S_IFDIR
					dirs = append(dirs, childRel)
				}
				res = append(res, fuse.DirEntry{Name: de.Name(), Mode: mode, Ino: hashPath(childRel)})
			}
			p.recordVisitedDir(rel, 0, time.Time{})
			p.recordVisitedDirs(dirs)
			return res, 0
		})
		if errno == 0 {
			return out, 0
		}
		if p.isOnline() {
			return nil, errno
		}
	}
	if rel != "" {
		e, ok := p.offlineEntry(rel)
		if !ok {
			return nil, syscall.ENOENT
		}
		if !e.IsDir {
			return nil, syscall.ENOTDIR
		}
	}

	modes := map[string]uint32{}
	if p.visited != nil {
		if names, err := p.visited.ListChildren(rel); err == nil {
			for _, name := range names {
				modes[name] = syscall.S_IFDIR
			}
		}
	}
	p.mu.RLock()
	for name := range p.derivedChildren[rel] {
		modes[name] = syscall.S_IFDIR
	}
	for _, name := range p.cacheChildren[rel] {
		if ce, ok := p.cacheFiles[joinRel(rel, name)]; ok {
			mode := uint32(syscall.S_IFREG)
			if ce.IsDir {
				mode = syscall.S_IFDIR
			}
			modes[name] = mode
		}
	}
	for _, name := range p.pinChildren[rel] {
		if pe, ok := p.pinEntries[joinRel(rel, name)]; ok {
			mode := uint32(syscall.S_IFREG)
			if pe.IsDir {
				mode = syscall.S_IFDIR
			}
			modes[name] = mode
		}
	}
	p.mu.RUnlock()

	names := make([]string, 0, len(modes))
	for name := range modes {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]fuse.DirEntry, 0, len(names))
	for _, name := range names {
		childRel := joinRel(rel, name)
		out = append(out, fuse.DirEntry{Name: name, Mode: modes[name], Ino: hashPath(childRel)})
	}
	return out, 0
}

func (n *Node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	rel := n.relPath()
	writable := flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC|syscall.O_APPEND) != 0
	p := n.p
	if writable {
		if errno := p.prepareMutation(); errno != 0 {
			return nil, 0, errno
		}
		f, errno := p.openOnline(rel, flags, true)
		if errno != 0 {
			return nil, 0, errno
		}
		p.openWritable.Add(1)
		return &proxyFile{p: p, rel: rel, f: f, writable: true}, 0, 0
	}
	p.waitForBackingRecovery()
	if p.isOnline() {
		f, errno := p.openOnline(rel, flags, false)
		if errno == 0 {
			return &proxyFile{p: p, rel: rel, f: f}, 0, 0
		}
		if p.isOnline() {
			return nil, 0, errno
		}
	}
	fh, errno := p.openOffline(rel)
	if errno != 0 {
		return nil, 0, errno
	}
	var fuseFlags uint32
	if pf, ok := fh.(*proxyFile); ok && !pf.complete {
		fuseFlags = fuse.FOPEN_DIRECT_IO
	}
	return fh, fuseFlags, 0
}

func (p *Proxy) openOnline(rel string, flags uint32, writable bool) (*os.File, syscall.Errno) {
	return retryOnline(p, "open "+rel, func() (*os.File, syscall.Errno) {
		openFlags := int(flags &^ (syscall.O_APPEND | fuse.FMODE_EXEC))
		if openFlags&syscall.O_CREAT != 0 {
			openFlags |= syscall.O_CLOEXEC
		}
		done := p.beginRemote()
		fd, err := syscall.Open(p.backingPath(rel), openFlags, 0644)
		done()
		if err != nil {
			return nil, errnoOf(err)
		}
		return os.NewFile(uintptr(fd), p.backingPath(rel)), 0
	})
}

func (p *Proxy) openOffline(rel string) (fs.FileHandle, syscall.Errno) {
	// Pinned copy wins offline: it is never evicted.
	pinPath := p.pinPath(rel)
	if st, err := os.Stat(pinPath); err == nil && st.Mode().IsRegular() {
		fd, err := syscall.Open(pinPath, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if err != nil {
			return nil, errnoOf(err)
		}
		f := os.NewFile(uintptr(fd), pinPath)
		return &proxyFile{p: p, rel: rel, f: f, offline: true, complete: true,
			size: st.Size(), ranges: []CacheRange{{Pos: 0, Size: st.Size()}}}, 0
	}
	meta, err := readMetaFile(p.cacheMetaPath(rel))
	if err != nil {
		return nil, syscall.ENOENT
	}
	dataPath := p.cacheDataPath(rel)
	st, err := os.Stat(dataPath)
	if err != nil || !st.Mode().IsRegular() {
		return nil, syscall.ENOENT
	}
	if meta.Size > 0 && len(meta.Rs) == 0 {
		return nil, syscall.ENOENT
	}
	merged, complete := mergeRanges(meta.Rs, meta.Size)
	fd, err := syscall.Open(dataPath, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, errnoOf(err)
	}
	f := os.NewFile(uintptr(fd), dataPath)
	return &proxyFile{p: p, rel: rel, f: f, offline: true, complete: complete,
		size: meta.Size, ranges: merged}, 0
}

func (n *Node) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return nil, nil, 0, errno
	}
	parentRel := n.relPath()
	rel := joinRel(parentRel, name)
	openFlags := int((flags &^ syscall.O_APPEND) | syscall.O_CREAT)
	var f *os.File
	var st syscall.Stat_t
	errno := retryVoid(p, "create "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		fd, err := syscall.Open(p.backingPath(rel), openFlags, mode&0777)
		if err != nil {
			return errnoOf(err)
		}
		if err := syscall.Fstat(fd, &st); err != nil {
			syscall.Close(fd)
			return errnoOf(err)
		}
		f = os.NewFile(uintptr(fd), p.backingPath(rel))
		return 0
	})
	if errno != 0 {
		return nil, nil, 0, errno
	}
	e := p.entryFromStat(rel, &st)
	p.recordVisitedDir(parentRel, 0, time.Time{})
	p.triggerScan()
	p.fillEntryOut(out, rel, e)
	child := &Node{p: p}
	ino := n.NewInode(ctx, child, p.stableAttr(e))
	p.openWritable.Add(1)
	return ino, &proxyFile{p: p, rel: rel, f: f, writable: true}, 0, 0
}

func (n *Node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return nil, errno
	}
	parentRel := n.relPath()
	rel := joinRel(parentRel, name)
	var st syscall.Stat_t
	errno := retryVoid(p, "mkdir "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		if err := syscall.Mkdir(p.backingPath(rel), mode&0777); err != nil {
			return errnoOf(err)
		}
		if err := syscall.Lstat(p.backingPath(rel), &st); err != nil {
			return errnoOf(err)
		}
		return 0
	})
	if errno != 0 {
		return nil, errno
	}
	e := p.entryFromStat(rel, &st)
	e.IsDir = true
	p.recordVisitedDir(parentRel, 0, time.Time{})
	p.recordVisitedDir(rel, e.Mode, e.ModTime)
	p.fillEntryOut(out, rel, e)
	return n.NewInode(ctx, &Node{p: p}, p.stableAttr(e)), 0
}

func (n *Node) Unlink(ctx context.Context, name string) syscall.Errno {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return errno
	}
	rel := joinRel(n.relPath(), name)
	errno := retryVoidNoRecover(p, "unlink "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		return errnoOf(syscall.Unlink(p.backingPath(rel)))
	})
	if errno != 0 {
		return errno
	}
	// Keep pin store consistent with explicit removals through the mount.
	_ = os.Remove(p.pinPath(rel))
	p.triggerScan()
	return 0
}

func (n *Node) Rmdir(ctx context.Context, name string) syscall.Errno {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return errno
	}
	rel := joinRel(n.relPath(), name)
	errno := retryVoidNoRecover(p, "rmdir "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		return errnoOf(syscall.Rmdir(p.backingPath(rel)))
	})
	if errno != 0 {
		return errno
	}
	_ = os.RemoveAll(p.pinPath(rel))
	p.removeVisitedSubtree(rel)
	p.triggerScan()
	return 0
}

func (n *Node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return errno
	}
	np, ok := newParent.(*Node)
	if !ok || np.p != p {
		return syscall.EXDEV
	}
	oldRel := joinRel(n.relPath(), name)
	newRel := joinRel(np.relPath(), newName)
	errno := retryVoidNoRecover(p, "rename "+oldRel+" -> "+newRel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		if flags == 0 {
			return errnoOf(syscall.Rename(p.backingPath(oldRel), p.backingPath(newRel)))
		}
		return errnoOf(unix.Renameat2(unix.AT_FDCWD, p.backingPath(oldRel), unix.AT_FDCWD, p.backingPath(newRel), uint(flags)))
	})
	if errno != 0 {
		return errno
	}
	pinOld := p.pinPath(oldRel)
	pinNew := p.pinPath(newRel)
	if _, statErr := os.Lstat(pinOld); statErr == nil {
		_ = os.MkdirAll(filepath.Dir(pinNew), 0700)
		_ = os.Rename(pinOld, pinNew)
	}
	p.renameVisitedSubtree(oldRel, newRel)
	p.triggerScan()
	return 0
}

func (n *Node) Setattr(ctx context.Context, f fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return errno
	}
	rel := n.relPath()
	if pf, ok := f.(*proxyFile); ok && pf != nil {
		if errno := pf.Setattr(ctx, in, out); errno != 0 {
			return errno
		}
		p.triggerScan()
		return 0
	}
	path := p.backingPath(rel)
	var st syscall.Stat_t
	errno := retryVoid(p, "setattr "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		if m, ok := in.GetMode(); ok {
			if err := syscall.Chmod(path, m); err != nil {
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
			if err := unix.Fchownat(unix.AT_FDCWD, path, suid, sgid, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return errnoOf(err)
			}
		}
		if sz, ok := in.GetSize(); ok {
			if err := syscall.Truncate(path, int64(sz)); err != nil {
				return errnoOf(err)
			}
		}
		mtime, mok := in.GetMTime()
		atime, aok := in.GetATime()
		if mok || aok {
			ta := unix.Timespec{Nsec: unix.UTIME_OMIT}
			tm := unix.Timespec{Nsec: unix.UTIME_OMIT}
			if aok {
				ta = unix.NsecToTimespec(atime.UnixNano())
			}
			if mok {
				tm = unix.NsecToTimespec(mtime.UnixNano())
			}
			if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{ta, tm}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return errnoOf(err)
			}
		}
		if err := syscall.Lstat(path, &st); err != nil {
			return errnoOf(err)
		}
		return 0
	})
	if errno != 0 {
		return errno
	}
	e := p.entryFromStat(rel, &st)
	p.fillAttrOut(out, rel, e)
	p.triggerScan()
	return 0
}

func (n *Node) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.p
	if errno := p.prepareMutation(); errno != 0 {
		return nil, errno
	}
	rel := joinRel(n.relPath(), name)
	var st syscall.Stat_t
	errno := retryVoid(p, "symlink "+rel, func() syscall.Errno {
		done := p.beginRemote()
		defer done()
		if err := syscall.Symlink(target, p.backingPath(rel)); err != nil {
			return errnoOf(err)
		}
		if err := syscall.Lstat(p.backingPath(rel), &st); err != nil {
			return errnoOf(err)
		}
		return 0
	})
	if errno != 0 {
		return nil, errno
	}
	e := p.entryFromStat(rel, &st)
	p.fillEntryOut(out, rel, e)
	return n.NewInode(ctx, &Node{p: p}, p.stableAttr(e)), 0
}

func (n *Node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	p := n.p
	p.waitForBackingRecovery()
	if !p.isOnline() {
		return nil, syscall.ENOENT
	}
	done := p.beginRemote()
	defer done()
	buf := make([]byte, 4096)
	sz, err := syscall.Readlink(p.backingPath(n.relPath()), buf)
	if err != nil {
		return nil, errnoOf(err)
	}
	return buf[:sz], 0
}
