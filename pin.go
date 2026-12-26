package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

type PinSummary struct {
	Path    string   `json:"path"`
	Files   int      `json:"files"`
	Bytes   int64    `json:"bytes"`
	Skipped []string `json:"skipped,omitempty"`
	Message string   `json:"message,omitempty"`
}

type PinItem struct {
	Path  string `json:"path"`
	IsDir bool   `json:"is_dir"`
	Size  int64  `json:"size"`
}

func (p *Proxy) isPinned(rel string) bool {
	st, err := os.Lstat(p.pinPath(rel))
	return err == nil && st.Mode().IsRegular()
}

func (p *Proxy) Pin(rel string, force bool) (PinSummary, error) {
	rel, err := cleanRel(rel)
	if err != nil {
		return PinSummary{}, err
	}
	if rel == "" {
		return PinSummary{}, fmt.Errorf("refusing to pin the share root; pin a subdirectory or file")
	}
	p.pinMu.Lock()
	defer p.pinMu.Unlock()
	sum := PinSummary{Path: rel}
	if p.isOnline() {
		if err := p.pinOnline(rel, force, &sum); err != nil {
			return sum, err
		}
	} else {
		if err := p.pinOffline(rel, &sum); err != nil {
			return sum, err
		}
	}
	p.scanPin()
	p.triggerScan()
	if len(sum.Skipped) > 0 {
		sum.Message = fmt.Sprintf("pinned %d file(s), %d bytes; skipped %d incomplete/cached-missing item(s)", sum.Files, sum.Bytes, len(sum.Skipped))
	} else {
		sum.Message = fmt.Sprintf("pinned %d file(s), %d bytes", sum.Files, sum.Bytes)
	}
	return sum, nil
}

func (p *Proxy) pinOnline(rel string, force bool, sum *PinSummary) error {
	fi, errno := p.lstatTracked(rel)
	if errno != 0 {
		return fmt.Errorf("stat %s: %v", rel, errno)
	}
	if fi.IsDir() {
		if err := os.MkdirAll(p.pinPath(rel), 0700); err != nil {
			return err
		}
		return p.pinDirOnline(rel, force, sum)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file or directory", rel)
	}
	added, err := p.ensurePinnedFile(rel, force)
	if err != nil {
		return err
	}
	if added {
		sum.Files++
		if st, err := os.Stat(p.pinPath(rel)); err == nil {
			sum.Bytes += st.Size()
		}
	}
	return nil
}

func (p *Proxy) pinDirOnline(rel string, force bool, sum *PinSummary) error {
	des, errno := p.readDirTracked(rel)
	if errno != 0 {
		return fmt.Errorf("readdir %s: %v", rel, errno)
	}
	for _, de := range des {
		if p.forcedOffline.Load() {
			return fmt.Errorf("pin interrupted: system is going to sleep / offline mode")
		}
		childRel := joinRel(rel, de.Name())
		fi, errno := p.lstatTracked(childRel)
		if errno != 0 {
			sum.Skipped = append(sum.Skipped, childRel+": "+errno.Error())
			continue
		}
		if fi.IsDir() {
			if err := os.MkdirAll(p.pinPath(childRel), 0700); err != nil {
				return err
			}
			if err := p.pinDirOnline(childRel, force, sum); err != nil {
				return err
			}
		} else if fi.Mode().IsRegular() {
			added, err := p.ensurePinnedFile(childRel, force)
			if err != nil {
				sum.Skipped = append(sum.Skipped, childRel+": "+err.Error())
				continue
			}
			if added {
				sum.Files++
				if st, err := os.Stat(p.pinPath(childRel)); err == nil {
					sum.Bytes += st.Size()
				}
			}
		}
	}
	return nil
}

// ensurePinnedFile makes sure rel is completely present in rclone's cache
// and hardlinks it into the pin store. It returns true if the pin link was
// created/updated.
func (p *Proxy) ensurePinnedFile(rel string, force bool) (bool, error) {
	pinPath := p.pinPath(rel)
	if st, err := os.Lstat(pinPath); err == nil && st.IsDir() {
		return false, fmt.Errorf("%s is a directory in pin store", rel)
	}
	if p.isOnline() {
		if !force {
			if meta, err := readMetaFile(p.cacheMetaPath(rel)); err == nil {
				if _, complete := mergeRanges(meta.Rs, meta.Size); complete {
					if dataSt, err := os.Stat(p.cacheDataPath(rel)); err == nil {
						if pinSt, err := os.Stat(pinPath); err == nil && os.SameFile(dataSt, pinSt) {
							return false, nil
						}
					}
				}
			}
		}
		fi, errno := p.lstatTracked(rel)
		if errno != 0 {
			return false, fmt.Errorf("stat %s: %v", rel, errno)
		}
		// Force rclone to download the file completely into its VFS cache.
		done := p.beginRemote()
		fd, err := syscall.Open(p.backingPath(rel), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		done()
		if err != nil {
			return false, fmt.Errorf("open %s: %v", rel, errnoOf(err))
		}
		f := os.NewFile(uintptr(fd), p.backingPath(rel))
		buf := make([]byte, 1<<20)
		var readErr error
		for {
			if p.forcedOffline.Load() {
				readErr = fmt.Errorf("interrupted by offline transition")
				break
			}
			done := p.beginRemote()
			n, err := f.Read(buf)
			done()
			if n > 0 {
				continue
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				readErr = err
				break
			}
		}
		_ = f.Close()
		if readErr != nil {
			return false, fmt.Errorf("download %s: %v", rel, readErr)
		}
		// Since we just read the whole file through rclone's VFS cache, the
		// cache data file is complete even if vfsMeta is flushed later
		// (rclone keeps file handles cached for a few seconds by default).
		if dataSt, err := os.Stat(p.cacheDataPath(rel)); err == nil && dataSt.Mode().IsRegular() &&
			(fi.Size() < 0 || dataSt.Size() == fi.Size()) {
			if err := p.linkCacheToPin(rel); err == nil {
				return true, nil
			}
		}
		// Fallback: wait briefly for metadata, then copy directly.
		deadline := time.Now().Add(1500 * time.Millisecond)
		for {
			if m, err := readMetaFile(p.cacheMetaPath(rel)); err == nil {
				if _, complete := mergeRanges(m.Rs, m.Size); complete {
					if err := p.linkCacheToPin(rel); err == nil {
						return true, nil
					}
				}
			}
			if time.Now().After(deadline) || p.forcedOffline.Load() {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		return true, p.copyBackingToPin(rel)
	}
	// Offline: only already complete cache files can be pinned.
	meta, err := readMetaFile(p.cacheMetaPath(rel))
	if err != nil {
		return false, fmt.Errorf("offline and no cache metadata for %s", rel)
	}
	if _, complete := mergeRanges(meta.Rs, meta.Size); !complete {
		return false, fmt.Errorf("offline and %s is not fully cached", rel)
	}
	if _, err := os.Stat(p.cacheDataPath(rel)); err != nil {
		return false, fmt.Errorf("offline and cache data for %s is missing", rel)
	}
	if err := p.linkCacheToPin(rel); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Proxy) linkCacheToPin(rel string) error {
	cacheData := p.cacheDataPath(rel)
	pinPath := p.pinPath(rel)
	if err := os.MkdirAll(filepath.Dir(pinPath), 0700); err != nil {
		return err
	}
	if pinSt, err := os.Stat(pinPath); err == nil {
		if dataSt, err2 := os.Stat(cacheData); err2 == nil && os.SameFile(pinSt, dataSt) {
			return nil
		}
	}
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(filepath.Dir(pinPath), ".rclone-proxy-tmp-"+hex.EncodeToString(rnd[:]))
	if err := os.Link(cacheData, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, pinPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (p *Proxy) copyBackingToPin(rel string) error {
	pinPath := p.pinPath(rel)
	if err := os.MkdirAll(filepath.Dir(pinPath), 0700); err != nil {
		return err
	}
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(filepath.Dir(pinPath), ".rclone-proxy-tmp-"+hex.EncodeToString(rnd[:]))
	done := p.beginRemote()
	srcFd, err := syscall.Open(p.backingPath(rel), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	done()
	if err != nil {
		return errnoOf(err)
	}
	src := os.NewFile(uintptr(srcFd), p.backingPath(rel))
	defer src.Close()
	dst, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	for {
		if p.forcedOffline.Load() {
			dst.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("interrupted by offline transition")
		}
		done := p.beginRemote()
		n, rerr := src.Read(buf)
		done()
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				dst.Close()
				_ = os.Remove(tmp)
				return werr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			dst.Close()
			_ = os.Remove(tmp)
			return rerr
		}
	}
	if err := dst.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, pinPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (p *Proxy) pinOffline(rel string, sum *PinSummary) error {
	e, ok := p.offlineEntry(rel)
	if !ok {
		return fmt.Errorf("offline: %s is not in the local cache", rel)
	}
	if !e.IsDir {
		if e.Pinned {
			return nil
		}
		if !e.Complete {
			return fmt.Errorf("offline: %s is only partially cached", rel)
		}
		added, err := p.ensurePinnedFile(rel, false)
		if err != nil {
			return err
		}
		if added {
			sum.Files++
			if st, err := os.Stat(p.pinPath(rel)); err == nil {
				sum.Bytes += st.Size()
			}
		}
		return nil
	}
	// Directory: pin everything currently available in the offline view
	// (visited directory skeleton plus completely cached files).
	var dirs []string
	if p.visited != nil {
		_ = p.visited.WalkDirs(rel, false, func(d string, _ DirMeta) error {
			dirs = append(dirs, d)
			return nil
		})
	}
	p.mu.RLock()
	var files []Entry
	prefix := rel + "/"
	for k, v := range p.cacheFiles {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if _, pinned := p.pinEntries[k]; pinned {
			continue
		}
		files = append(files, v)
	}
	p.mu.RUnlock()
	sort.Slice(files, func(i, j int) bool { return files[i].Rel < files[j].Rel })
	sort.Strings(dirs)
	for _, d := range dirs {
		if err := os.MkdirAll(p.pinPath(d), 0700); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(p.pinPath(rel), 0700); err != nil {
		return err
	}
	for _, f := range files {
		if f.Pinned {
			continue
		}
		if !f.Complete {
			sum.Skipped = append(sum.Skipped, f.Rel+": partially cached")
			continue
		}
		added, err := p.ensurePinnedFile(f.Rel, false)
		if err != nil {
			sum.Skipped = append(sum.Skipped, f.Rel+": "+err.Error())
			continue
		}
		if added {
			sum.Files++
			if st, err := os.Stat(p.pinPath(f.Rel)); err == nil {
				sum.Bytes += st.Size()
			}
		}
	}
	return nil
}

func (p *Proxy) refreshPinIfPinned(rel string) {
	pinSt, err := os.Stat(p.pinPath(rel))
	if err != nil || !pinSt.Mode().IsRegular() {
		return
	}
	meta, err := readMetaFile(p.cacheMetaPath(rel))
	if err != nil {
		return
	}
	if _, complete := mergeRanges(meta.Rs, meta.Size); !complete {
		return
	}
	dataSt, err := os.Stat(p.cacheDataPath(rel))
	if err != nil || !dataSt.Mode().IsRegular() {
		return
	}
	if os.SameFile(pinSt, dataSt) {
		return
	}
	if err := p.linkCacheToPin(rel); err != nil {
		p.log.Printf("refresh pin %s: %v", rel, err)
		return
	}
	p.scanPin()
}

func (p *Proxy) Unpin(rel string) error {
	rel, err := cleanRel(rel)
	if err != nil {
		return err
	}
	if rel == "" {
		return fmt.Errorf("refusing to unpin the share root")
	}
	p.pinMu.Lock()
	defer p.pinMu.Unlock()
	pinPath := p.pinPath(rel)
	if _, err := os.Lstat(pinPath); err != nil {
		return fmt.Errorf("%s is not pinned", rel)
	}
	if err := os.RemoveAll(pinPath); err != nil {
		return err
	}
	p.prunePinParents(filepath.Dir(pinPath))
	p.scanPin()
	p.triggerScan()
	return nil
}

func (p *Proxy) prunePinParents(dir string) {
	root := filepath.Clean(p.cfg.PinDir)
	dir = filepath.Clean(dir)
	for dir != root && strings.HasPrefix(dir, root+string(filepath.Separator)) {
		if err := os.Remove(dir); err != nil {
			break
		}
		dir = filepath.Dir(dir)
	}
}

func (p *Proxy) ListPinned() []PinItem {
	var items []PinItem
	root := p.cfg.PinDir
	_ = filepath.WalkDir(root, func(full string, d os.DirEntry, err error) error {
		if err != nil || full == root {
			return nil
		}
		relOS, err := filepath.Rel(root, full)
		if err != nil {
			return nil
		}
		rel := filepath.ToSlash(relOS)
		if strings.HasPrefix(filepath.Base(rel), ".rclone-proxy-tmp-") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		item := PinItem{Path: rel, IsDir: info.IsDir()}
		if !info.IsDir() {
			item.Size = info.Size()
		}
		items = append(items, item)
		return nil
	})
	sort.Slice(items, func(i, j int) bool { return items[i].Path < items[j].Path })
	return items
}

func (p *Proxy) lstatTracked(rel string) (os.FileInfo, syscall.Errno) {
	done := p.beginRemote()
	defer done()
	fi, err := os.Lstat(p.backingPath(rel))
	if err != nil {
		return nil, errnoOf(err)
	}
	return fi, 0
}

func (p *Proxy) readDirTracked(rel string) ([]os.DirEntry, syscall.Errno) {
	done := p.beginRemote()
	defer done()
	des, err := os.ReadDir(p.backingPath(rel))
	if err != nil {
		return nil, errnoOf(err)
	}
	return des, 0
}
