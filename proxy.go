package main

import (
	"encoding/json"
	"errors"
	"hash/fnv"
	"log"
	"net"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Config struct {
	Mount              string
	Backing            string
	CacheVFS           string
	CacheMeta          string
	PinDir             string
	StateFile          string
	StatsFile          string
	Visited            bool
	Socket             string
	ProbeAddr          string
	Instance           string
	UID                int
	GID                int
	AllowOther         bool
	NoDBus             bool
	ProbeInterval      time.Duration
	ProbeTimeout       time.Duration
	ProbeFailThreshold int
	ScanInterval       time.Duration
	WakeTimeout        time.Duration
	WakeRetryInterval  time.Duration
	FastEIOGrace       time.Duration
	RecoverTimeout     time.Duration
	Remote             string
	RcloneConfig       string
	BackingService     string
	StatsInterval      time.Duration
	StatsTimeout       time.Duration
}

type DirMeta struct {
	Mode    uint32 `json:"mode,omitempty"`
	ModTime int64  `json:"mtime_ns,omitempty"`
}

type Entry struct {
	Rel      string
	IsDir    bool
	Mode     uint32
	Size     int64
	ModTime  time.Time
	Cached   bool
	Complete bool
	Pinned   bool
}

type CacheRange struct {
	Pos  int64 `json:"Pos"`
	Size int64 `json:"Size"`
}

type vfsMeta struct {
	ModTime string       `json:"ModTime"`
	ATime   string       `json:"ATime"`
	Size    int64        `json:"Size"`
	Rs      []CacheRange `json:"Rs"`
	Dirty   bool         `json:"Dirty"`
}

type Proxy struct {
	cfg Config
	log *log.Logger

	mu              sync.RWMutex
	cacheFiles      map[string]Entry
	pinEntries      map[string]Entry
	cacheChildren   map[string][]string
	pinChildren     map[string][]string
	derivedDirs     map[string]struct{}
	derivedChildren map[string]map[string]struct{}
	visited         *visitedStore

	forcedOffline  atomic.Bool
	probeOK        atomic.Bool
	probeFailures  atomic.Int32
	probeDown      atomic.Bool
	backingMounted atomic.Bool
	online         atomic.Bool
	recovering     atomic.Bool
	waking         atomic.Int32
	openWritable   atomic.Int32

	onlineMu       sync.Mutex
	onlineWait     chan struct{}
	mountpointHook func() bool

	remoteMu    sync.Mutex
	remoteOps   int
	remoteIdle  chan struct{}
	remoteTotal atomic.Int64

	statsMu         sync.RWMutex
	remoteStats     *RemoteStats
	statsCh         chan struct{}
	statsRefreshMu  sync.Mutex
	statsRefreshing bool

	recoverMu         sync.Mutex
	recoverInProgress bool
	recoverDone       chan struct{}
	recoverLastErr    error
	lastRecover       time.Time
	recoverHook       func() error

	scanReq chan struct{}
	pinMu   sync.Mutex
	inhibit *os.File
	sleepMu sync.Mutex

	stopCh chan struct{}
}

func NewProxy(cfg Config, logger *log.Logger) (*Proxy, error) {
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 3 * time.Second
	}
	if cfg.ProbeFailThreshold <= 0 {
		cfg.ProbeFailThreshold = 3
	}
	if cfg.WakeTimeout <= 0 {
		cfg.WakeTimeout = 120 * time.Second
	}
	if cfg.WakeRetryInterval <= 0 {
		cfg.WakeRetryInterval = 500 * time.Millisecond
	}
	if cfg.FastEIOGrace <= 0 {
		cfg.FastEIOGrace = 10 * time.Second
	}
	if cfg.RecoverTimeout <= 0 {
		cfg.RecoverTimeout = 120 * time.Second
	}
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = 5 * time.Minute
	}
	if cfg.StatsTimeout <= 0 {
		cfg.StatsTimeout = 10 * time.Second
	}
	p := &Proxy{
		cfg:             cfg,
		log:             logger,
		cacheFiles:      map[string]Entry{},
		pinEntries:      map[string]Entry{},
		cacheChildren:   map[string][]string{},
		pinChildren:     map[string][]string{},
		derivedDirs:     map[string]struct{}{},
		derivedChildren: map[string]map[string]struct{}{},
		remoteIdle:      make(chan struct{}),
		scanReq:         make(chan struct{}, 1),
		statsCh:         make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}
	close(p.remoteIdle)
	if err := os.MkdirAll(cfg.PinDir, 0700); err != nil {
		return nil, err
	}
	if cfg.StatsFile != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.StatsFile), 0700); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Socket), 0700); err != nil {
		return nil, err
	}
	if cfg.Visited {
		if err := os.MkdirAll(filepath.Dir(cfg.StateFile), 0700); err != nil {
			return nil, err
		}
		if st, err := openVisitedStore(cfg.StateFile, logger); err != nil {
			logger.Printf("visited state disabled: %v", err)
		} else {
			p.visited = st
			logger.Printf("visited directory state enabled: %s", cfg.StateFile)
		}
	}
	if rs, err := loadRemoteStatsFile(cfg.StatsFile); err != nil {
		logger.Printf("cannot load remote stats: %v", err)
	} else if rs != nil {
		p.remoteStats = rs
	}
	p.scanPin()
	p.scanCache()
	return p, nil
}

func (p *Proxy) closeVisited() {
	if p.visited != nil {
		p.visited.Close()
	}
}

func (p *Proxy) flushVisited(timeout time.Duration) error {
	if p.visited == nil {
		return nil
	}
	if err := p.visited.Flush(timeout); err != nil {
		p.log.Printf("flush visited state: %v", err)
		return err
	}
	return nil
}

func (p *Proxy) isOnline() bool { return p.online.Load() }

func (p *Proxy) wakeTimeout() time.Duration {
	if p.cfg.WakeTimeout > 0 {
		return p.cfg.WakeTimeout
	}
	return 120 * time.Second
}

func (p *Proxy) notifyOnlineChange() {
	p.onlineMu.Lock()
	if p.onlineWait != nil {
		close(p.onlineWait)
	}
	p.onlineWait = make(chan struct{})
	p.onlineMu.Unlock()
}

func (p *Proxy) onlineNotifyCh() <-chan struct{} {
	p.onlineMu.Lock()
	defer p.onlineMu.Unlock()
	if p.onlineWait == nil {
		p.onlineWait = make(chan struct{})
	}
	return p.onlineWait
}

// waitingForBacking reports whether the proxy is offline only because the
// backing mount is temporarily absent (for example while the backing service
// is restarting), while the remote is not marked unreachable and offline was
// not forced by the user or suspend.
func (p *Proxy) waitingForBacking() bool {
	return !p.isOnline() && !p.forcedOffline.Load() && !p.probeDown.Load() &&
		(p.recovering.Load() || !p.backingMounted.Load())
}

func (p *Proxy) waitForOnline(deadline time.Time) bool {
	for {
		if p.isOnline() {
			return true
		}
		if !p.waitingForBacking() {
			return false
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		ch := p.onlineNotifyCh()
		if p.isOnline() {
			return true
		}
		if !p.waitingForBacking() {
			return false
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ch:
			timer.Stop()
		case <-timer.C:
			return false
		case <-p.stopCh:
			timer.Stop()
			return false
		}
	}
}

// waitForBackingRecovery waits up to wake-timeout for a transient backing
// outage to clear. Hard offline states return immediately.
func (p *Proxy) waitForBackingRecovery() {
	if p.isOnline() || !p.waitingForBacking() {
		return
	}
	_ = p.waitForOnline(time.Now().Add(p.wakeTimeout()))
}

// prepareMutation waits through a transient backing restart and reports
// whether mutating operations are currently allowed. Hard offline mode keeps
// returning EROFS immediately.
func (p *Proxy) prepareMutation() syscall.Errno {
	if p.isOnline() {
		return 0
	}
	p.waitForBackingRecovery()
	if p.isOnline() {
		return 0
	}
	return syscall.EROFS
}

func (p *Proxy) backingIsMounted() bool {
	if p.mountpointHook != nil {
		return p.mountpointHook()
	}
	return isMountpoint(p.cfg.Backing)
}

func (p *Proxy) updateOnline() bool {
	now := !p.probeDown.Load() && p.backingMounted.Load() && !p.forcedOffline.Load() && !p.recovering.Load()
	prev := p.online.Load()
	if now != prev {
		if now {
			p.online.Store(true)
			p.log.Printf("going ONLINE (probe=%v backing_mounted=%v forced_offline=%v recovering=%v)", p.probeOK.Load(), p.backingMounted.Load(), p.forcedOffline.Load(), p.recovering.Load())
			p.triggerScan()
			p.triggerStats()
		} else {
			// Persist the last visited delta and refresh local indexes before
			// exposing offline mode to FUSE callers.
			_ = p.flushVisited(1500 * time.Millisecond)
			p.scanCache()
			p.scanPin()
			p.online.Store(false)
			p.log.Printf("going OFFLINE (probe=%v backing_mounted=%v forced_offline=%v recovering=%v)", p.probeOK.Load(), p.backingMounted.Load(), p.forcedOffline.Load(), p.recovering.Load())
		}
	}
	// Wake operations waiting for a transient backing recovery even when the
	// online flag itself did not change (for example probe down or forced
	// offline while already offline).
	p.notifyOnlineChange()
	return now
}

func (p *Proxy) beginRemote() func() {
	p.remoteMu.Lock()
	if p.remoteOps == 0 {
		p.remoteIdle = make(chan struct{})
	}
	p.remoteOps++
	p.remoteMu.Unlock()
	p.remoteTotal.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			p.remoteMu.Lock()
			p.remoteOps--
			if p.remoteOps == 0 {
				close(p.remoteIdle)
			}
			p.remoteMu.Unlock()
		})
	}
}

func (p *Proxy) waitRemoteIdle(timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		p.remoteMu.Lock()
		if p.remoteOps == 0 {
			p.remoteMu.Unlock()
			return true
		}
		ch := p.remoteIdle
		p.remoteMu.Unlock()
		select {
		case <-ch:
			return true
		case <-deadline.C:
			return false
		}
	}
}

func (p *Proxy) remoteCount() int {
	p.remoteMu.Lock()
	defer p.remoteMu.Unlock()
	return p.remoteOps
}

func (p *Proxy) triggerScan() {
	select {
	case p.scanReq <- struct{}{}:
	default:
	}
}

func (p *Proxy) probeOnce() {
	ok := p.cfg.ProbeAddr == ""
	if p.cfg.ProbeAddr != "" {
		timeout := p.cfg.ProbeTimeout
		if timeout <= 0 {
			timeout = 3 * time.Second
		}
		c, err := net.DialTimeout("tcp", p.cfg.ProbeAddr, timeout)
		if err == nil {
			c.Close()
			ok = true
		}
	}
	p.probeOK.Store(ok)
	if ok {
		p.probeFailures.Store(0)
		p.probeDown.Store(false)
	} else {
		n := p.probeFailures.Add(1)
		threshold := int32(p.cfg.ProbeFailThreshold)
		if threshold <= 0 {
			threshold = 3
		}
		if n >= threshold && !p.probeDown.Swap(true) {
			p.log.Printf("probe failed %d times in a row: marking NAS unreachable", n)
		}
	}
	p.backingMounted.Store(p.backingIsMounted())
	p.updateOnline()
}

func (p *Proxy) probeLoop() {
	t := time.NewTicker(p.cfg.ProbeInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-t.C:
			p.probeOnce()
		}
	}
}

const minTriggeredScanGap = 5 * time.Second

func (p *Proxy) scanLoop() {
	t := time.NewTicker(p.cfg.ScanInterval)
	defer t.Stop()
	var lastScan time.Time
	for {
		select {
		case <-p.stopCh:
			return
		case <-p.scanReq:
			// File opens/releases can trigger scans in bursts. Coalesce them
			// and let the periodic scan cover anything skipped here.
			if !lastScan.IsZero() && time.Since(lastScan) < minTriggeredScanGap {
				continue
			}
			p.scanCache()
			p.scanPin()
			lastScan = time.Now()
		case <-t.C:
			p.scanCache()
			p.scanPin()
			lastScan = time.Now()
		}
	}
}

func isMountpoint(target string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	want := filepath.Clean(target)
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		mp := unescapeMount(fields[4])
		if filepath.Clean(mp) == want {
			return true
		}
	}
	return false
}

func unescapeMount(s string) string {
	// mountinfo escapes space, tab, newline and backslash as \040, \011, \012, \134
	repl := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return repl.Replace(s)
}

func (p *Proxy) backingPath(rel string) string {
	if rel == "" {
		return p.cfg.Backing
	}
	return filepath.Join(p.cfg.Backing, filepath.FromSlash(rel))
}

func (p *Proxy) cacheDataPath(rel string) string {
	return filepath.Join(p.cfg.CacheVFS, filepath.FromSlash(rel))
}

func (p *Proxy) cacheMetaPath(rel string) string {
	return filepath.Join(p.cfg.CacheMeta, filepath.FromSlash(rel))
}

func (p *Proxy) pinPath(rel string) string {
	if rel == "" {
		return p.cfg.PinDir
	}
	return filepath.Join(p.cfg.PinDir, filepath.FromSlash(rel))
}

func cleanRel(rel string) (string, error) {
	rel = strings.TrimSpace(rel)
	rel = strings.TrimPrefix(filepath.ToSlash(rel), "/")
	if rel == "." {
		rel = ""
	}
	if rel == "" {
		return "", nil
	}
	clean := path.Clean(rel)
	if clean == "." {
		return "", nil
	}
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", errors.New("path escapes share")
	}
	return clean, nil
}

func joinRel(parent, name string) string {
	if parent == "" {
		return name
	}
	if name == "" {
		return parent
	}
	return parent + "/" + name
}

func hashPath(rel string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(rel))
	v := h.Sum64()
	if v == 0 {
		v = 1
	}
	return v
}

func readMetaFile(path string) (*vfsMeta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m vfsMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func mergeRanges(in []CacheRange, size int64) (merged []CacheRange, complete bool) {
	if size <= 0 {
		return nil, true
	}
	rs := make([]CacheRange, 0, len(in))
	for _, r := range in {
		if r.Size <= 0 || r.Pos >= size {
			continue
		}
		if r.Pos < 0 {
			r.Size += r.Pos
			r.Pos = 0
			if r.Size <= 0 {
				continue
			}
		}
		if r.Pos+r.Size > size {
			r.Size = size - r.Pos
		}
		rs = append(rs, r)
	}
	if len(rs) == 0 {
		return nil, false
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].Pos < rs[j].Pos })
	cur := rs[0]
	for _, r := range rs[1:] {
		if r.Pos <= cur.Pos+cur.Size {
			end := cur.Pos + cur.Size
			if r.Pos+r.Size > end {
				cur.Size = r.Pos + r.Size - cur.Pos
			}
		} else {
			merged = append(merged, cur)
			cur = r
		}
	}
	merged = append(merged, cur)
	return merged, merged[0].Pos == 0 && merged[0].Size >= size
}

func (p *Proxy) scanCache() {
	cache := map[string]Entry{}
	_ = filepath.WalkDir(p.cfg.CacheMeta, func(full string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		relOS, err := filepath.Rel(p.cfg.CacheMeta, full)
		if err != nil {
			return nil
		}
		rel := filepath.ToSlash(relOS)
		meta, err := readMetaFile(full)
		if err != nil {
			return nil
		}
		dataPath := p.cacheDataPath(rel)
		st, err := os.Stat(dataPath)
		if err != nil || !st.Mode().IsRegular() {
			return nil
		}
		if meta.Size > 0 && len(meta.Rs) == 0 {
			// No downloaded ranges recorded; don't expose this as cached.
			return nil
		}
		_, complete := mergeRanges(meta.Rs, meta.Size)
		mod := time.Time{}
		if meta.ModTime != "" {
			if t, err := time.Parse(time.RFC3339Nano, meta.ModTime); err == nil {
				mod = t
			}
		}
		if mod.IsZero() {
			mod = st.ModTime()
		}
		cache[rel] = Entry{
			Rel:      rel,
			IsDir:    false,
			Mode:     syscall.S_IFREG | 0644,
			Size:     meta.Size,
			ModTime:  mod,
			Cached:   true,
			Complete: complete,
		}
		return nil
	})
	p.mu.Lock()
	if !entriesEqual(p.cacheFiles, cache) {
		p.cacheFiles = cache
		p.cacheChildren = buildChildIndex(cache)
		p.derivedDirs, p.derivedChildren = buildDerivedIndex(p.cacheFiles, p.pinEntries)
	}
	p.mu.Unlock()
	if p.syncPinnedFromCache(cache) {
		p.scanPin()
	}
}

func entriesEqual(a, b map[string]Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || v != w {
			return false
		}
	}
	return true
}

func (p *Proxy) syncPinnedFromCache(cache map[string]Entry) bool {
	p.mu.RLock()
	var pinned []string
	for rel, e := range p.pinEntries {
		if !e.IsDir {
			pinned = append(pinned, rel)
		}
	}
	p.mu.RUnlock()
	changed := false
	for _, rel := range pinned {
		ce, ok := cache[rel]
		if !ok || !ce.Complete {
			continue
		}
		pinSt, err := os.Stat(p.pinPath(rel))
		if err != nil || !pinSt.Mode().IsRegular() {
			continue
		}
		dataSt, err := os.Stat(p.cacheDataPath(rel))
		if err != nil || !dataSt.Mode().IsRegular() {
			continue
		}
		if os.SameFile(pinSt, dataSt) {
			continue
		}
		if err := p.linkCacheToPin(rel); err == nil {
			changed = true
			p.log.Printf("refreshed pinned copy %s from cache", rel)
		}
	}
	return changed
}

func (p *Proxy) scanPin() {
	entries := map[string]Entry{}
	root := p.cfg.PinDir
	_ = filepath.WalkDir(root, func(full string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if full == root {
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
		if info.IsDir() {
			entries[rel] = Entry{
				Rel: rel, IsDir: true, Mode: syscall.S_IFDIR | 0755,
				ModTime: info.ModTime(), Pinned: true, Cached: true, Complete: true,
			}
		} else if info.Mode().IsRegular() {
			entries[rel] = Entry{
				Rel: rel, IsDir: false, Mode: syscall.S_IFREG | 0644,
				Size: info.Size(), ModTime: info.ModTime(), Pinned: true, Cached: true, Complete: true,
			}
		}
		return nil
	})
	p.mu.Lock()
	if !entriesEqual(p.pinEntries, entries) {
		p.pinEntries = entries
		p.pinChildren = buildChildIndex(entries)
		p.derivedDirs, p.derivedChildren = buildDerivedIndex(p.cacheFiles, p.pinEntries)
	}
	p.mu.Unlock()
}

func (p *Proxy) recordVisitedDir(rel string, mode uint32, mod time.Time) {
	if p.visited == nil {
		return
	}
	rel, err := cleanRel(rel)
	if err != nil || rel == "" {
		return
	}
	dm := DirMeta{}
	if mode != 0 {
		dm.Mode = mode
	}
	if !mod.IsZero() {
		dm.ModTime = mod.UnixNano()
	}
	p.visited.Record(rel, dm)
}

func (p *Proxy) recordVisitedDirs(rels []string) {
	if p.visited == nil || len(rels) == 0 {
		return
	}
	clean := make([]string, 0, len(rels))
	for _, rel := range rels {
		r, err := cleanRel(rel)
		if err != nil || r == "" {
			continue
		}
		clean = append(clean, r)
	}
	p.visited.RecordMany(clean, nil)
}

func (p *Proxy) removeVisitedSubtree(rel string) {
	if p.visited == nil {
		return
	}
	if rel, err := cleanRel(rel); err == nil && rel != "" {
		p.visited.RemoveSubtree(rel)
	}
}

func (p *Proxy) renameVisitedSubtree(oldRel, newRel string) {
	if p.visited == nil {
		return
	}
	oldRel, errOld := cleanRel(oldRel)
	newRel, errNew := cleanRel(newRel)
	if errOld == nil && errNew == nil {
		p.visited.RenameSubtree(oldRel, newRel)
	}
}

func (p *Proxy) offlineEntry(rel string) (Entry, bool) {
	if rel == "" {
		return Entry{Rel: "", IsDir: true, Mode: syscall.S_IFDIR | 0755}, true
	}
	p.mu.RLock()
	pe, pinned := p.pinEntries[rel]
	ce, cached := p.cacheFiles[rel]
	p.mu.RUnlock()

	if pinned {
		e := pe
		e.Rel = rel
		e.Cached = true
		e.Complete = true
		e.Pinned = true
		if e.Mode == 0 {
			if e.IsDir {
				e.Mode = syscall.S_IFDIR | 0755
			} else {
				e.Mode = syscall.S_IFREG | 0644
			}
		}
		if !e.IsDir && cached && !ce.ModTime.IsZero() {
			e.ModTime = ce.ModTime
		}
		return e, true
	}
	if cached {
		ce.Rel = rel
		return ce, true
	}
	p.mu.RLock()
	_, derived := p.derivedDirs[rel]
	p.mu.RUnlock()
	if derived {
		return Entry{Rel: rel, IsDir: true, Mode: syscall.S_IFDIR | 0755}, true
	}
	if p.visited != nil {
		if dm, ok := p.visited.LookupDir(rel); ok {
			mode := dm.Mode
			if mode == 0 {
				mode = syscall.S_IFDIR | 0755
			}
			e := Entry{Rel: rel, IsDir: true, Mode: mode}
			if dm.ModTime != 0 {
				e.ModTime = time.Unix(0, dm.ModTime)
			}
			return e, true
		}
	}
	return Entry{}, false
}

func (p *Proxy) entryFromStat(rel string, st *syscall.Stat_t) Entry {
	isDir := st.Mode&syscall.S_IFMT == syscall.S_IFDIR
	perms := uint32(st.Mode & 0777)
	mode := uint32(st.Mode)
	if isDir {
		if perms == 0 {
			perms = 0755
		}
		mode = syscall.S_IFDIR | perms
	} else if st.Mode&syscall.S_IFMT == syscall.S_IFREG {
		if perms == 0 {
			perms = 0644
		}
		mode = syscall.S_IFREG | perms
	}
	return Entry{
		Rel:     rel,
		IsDir:   isDir,
		Mode:    mode,
		Size:    st.Size,
		ModTime: time.Unix(st.Mtim.Sec, st.Mtim.Nsec),
	}
}
