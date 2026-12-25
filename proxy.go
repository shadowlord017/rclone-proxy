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
	Remote             string
	RcloneConfig       string
	BackingService     string
	StatsInterval      time.Duration
	StatsTimeout       time.Duration
	StateSaveInterval  time.Duration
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

type savedState struct {
	VisitedDirs map[string]DirMeta `json:"visited_dirs"`
	RemoteStats *RemoteStats       `json:"remote_stats,omitempty"`
}

type Proxy struct {
	cfg Config
	log *log.Logger

	mu          sync.RWMutex
	visitedDirs map[string]DirMeta
	cacheFiles  map[string]Entry
	pinEntries  map[string]Entry
	tree        map[string]Entry
	children    map[string][]string
	stateDirty  atomic.Bool

	forcedOffline  atomic.Bool
	probeOK        atomic.Bool
	probeFailures  atomic.Int32
	probeDown      atomic.Bool
	backingMounted atomic.Bool
	online         atomic.Bool
	waking         atomic.Int32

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
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = 5 * time.Minute
	}
	if cfg.StatsTimeout <= 0 {
		cfg.StatsTimeout = 10 * time.Second
	}
	if cfg.StateSaveInterval <= 0 {
		cfg.StateSaveInterval = 2 * time.Minute
	}
	p := &Proxy{
		cfg:         cfg,
		log:         logger,
		visitedDirs: map[string]DirMeta{},
		cacheFiles:  map[string]Entry{},
		pinEntries:  map[string]Entry{},
		tree:        map[string]Entry{},
		children:    map[string][]string{},
		remoteIdle:  make(chan struct{}),
		scanReq:     make(chan struct{}, 1),
		statsCh:     make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}
	close(p.remoteIdle)
	if err := os.MkdirAll(cfg.PinDir, 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.StateFile), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Socket), 0700); err != nil {
		return nil, err
	}
	p.loadState()
	p.scanPin()
	p.scanCache()
	return p, nil
}

func (p *Proxy) isOnline() bool { return p.online.Load() }

func (p *Proxy) updateOnline() bool {
	now := !p.probeDown.Load() && p.backingMounted.Load() && !p.forcedOffline.Load()
	prev := p.online.Swap(now)
	if now != prev {
		if now {
			p.log.Printf("going ONLINE (probe=%v backing_mounted=%v forced_offline=%v)", p.probeOK.Load(), p.backingMounted.Load(), p.forcedOffline.Load())
			p.triggerScan()
			p.triggerStats()
		} else {
			p.log.Printf("going OFFLINE (probe=%v backing_mounted=%v forced_offline=%v)", p.probeOK.Load(), p.backingMounted.Load(), p.forcedOffline.Load())
			// Make sure everything already downloaded is visible offline.
			p.scanCache()
			p.scanPin()
		}
	}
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
	p.backingMounted.Store(isMountpoint(p.cfg.Backing))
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
		p.rebuildTreeLocked()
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
		p.rebuildTreeLocked()
	}
	p.mu.Unlock()
}

func (p *Proxy) rebuildTreeLocked() {
	tree := map[string]Entry{
		"": {Rel: "", IsDir: true, Mode: syscall.S_IFDIR | 0755, ModTime: time.Now()},
	}
	var ensureDir func(string)
	ensureDir = func(rel string) {
		if rel == "" {
			return
		}
		if _, ok := tree[rel]; ok {
			return
		}
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		ensureDir(parent)
		tree[rel] = Entry{Rel: rel, IsDir: true, Mode: syscall.S_IFDIR | 0755}
	}
	for rel, dm := range p.visitedDirs {
		if rel == "" {
			continue
		}
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		ensureDir(parent)
		e := tree[rel]
		e.Rel = rel
		e.IsDir = true
		e.Mode = syscall.S_IFDIR | 0755
		if dm.Mode != 0 {
			e.Mode = dm.Mode
		}
		if dm.ModTime != 0 {
			e.ModTime = time.Unix(0, dm.ModTime)
		}
		tree[rel] = e
	}
	for rel, ce := range p.cacheFiles {
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		ensureDir(parent)
		tree[rel] = ce
	}
	for rel, pe := range p.pinEntries {
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		ensureDir(parent)
		if pe.IsDir {
			e := tree[rel]
			e.Rel = rel
			e.IsDir = true
			e.Mode = pe.Mode
			if pe.ModTime.After(e.ModTime) || e.ModTime.IsZero() {
				e.ModTime = pe.ModTime
			}
			e.Pinned = true
			e.Cached = true
			e.Complete = true
			tree[rel] = e
		} else {
			e := tree[rel]
			// Pinned copy is authoritative for offline reads.
			e.Rel = rel
			e.IsDir = false
			e.Mode = pe.Mode
			e.Size = pe.Size
			if ce, ok := p.cacheFiles[rel]; ok && !ce.ModTime.IsZero() {
				e.ModTime = ce.ModTime
			} else {
				e.ModTime = pe.ModTime
			}
			e.Cached = true
			e.Complete = true
			e.Pinned = true
			tree[rel] = e
		}
	}
	children := map[string][]string{}
	for rel := range tree {
		if rel == "" {
			continue
		}
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		children[parent] = append(children[parent], path.Base(rel))
	}
	for k := range children {
		sort.Strings(children[k])
	}
	p.tree = tree
	p.children = children
}

func (p *Proxy) ensureTreeRootLocked() Entry {
	e, ok := p.tree[""]
	if !ok {
		e = Entry{Rel: "", IsDir: true, Mode: syscall.S_IFDIR | 0755, ModTime: time.Now()}
		p.tree[""] = e
	}
	return e
}

func (p *Proxy) addTreeChildLocked(parent, name string) {
	if name == "" || name == "." || name == "/" {
		return
	}
	list := p.children[parent]
	i := sort.SearchStrings(list, name)
	if i < len(list) && list[i] == name {
		return
	}
	list = append(list, "")
	copy(list[i+1:], list[i:])
	list[i] = name
	p.children[parent] = list
}

// ensureTreeDirLocked adds rel and any missing ancestors to the offline tree
// without rebuilding the whole tree. p.mu must be write-locked.
func (p *Proxy) ensureTreeDirLocked(rel string) Entry {
	if rel == "" {
		return p.ensureTreeRootLocked()
	}
	if e, ok := p.tree[rel]; ok {
		if !e.IsDir {
			e.IsDir = true
			e.Mode = syscall.S_IFDIR | 0755
			e.Size = 0
			p.tree[rel] = e
		}
		return p.tree[rel]
	}
	parent := path.Dir(rel)
	if parent == "." {
		parent = ""
	}
	p.ensureTreeDirLocked(parent)
	e := Entry{Rel: rel, IsDir: true, Mode: syscall.S_IFDIR | 0755}
	p.tree[rel] = e
	p.addTreeChildLocked(parent, path.Base(rel))
	return e
}

func (p *Proxy) setVisitedTreeLocked(rel string, dm DirMeta) {
	e := p.ensureTreeDirLocked(rel)
	e.Rel = rel
	e.IsDir = true
	if dm.Mode != 0 {
		e.Mode = dm.Mode
	} else if e.Mode == 0 {
		e.Mode = syscall.S_IFDIR | 0755
	}
	if dm.ModTime != 0 {
		e.ModTime = time.Unix(0, dm.ModTime)
	}
	p.tree[rel] = e
}

func (p *Proxy) recordVisitedDir(rel string, mode uint32, mod time.Time) {
	rel, err := cleanRel(rel)
	if err != nil || rel == "" {
		return
	}
	p.mu.Lock()
	old, ok := p.visitedDirs[rel]
	dm := old
	changed := !ok
	if mode != 0 && dm.Mode != mode {
		dm.Mode = mode
		changed = true
	}
	if !mod.IsZero() {
		ns := mod.UnixNano()
		if dm.ModTime != ns {
			dm.ModTime = ns
			changed = true
		}
	}
	if changed {
		p.visitedDirs[rel] = dm
		p.stateDirty.Store(true)
		p.setVisitedTreeLocked(rel, dm)
	}
	p.mu.Unlock()
}

func (p *Proxy) recordVisitedDirs(rels []string) {
	if len(rels) == 0 {
		return
	}
	p.mu.Lock()
	var added []string
	for _, rel := range rels {
		if rel == "" {
			continue
		}
		if _, ok := p.visitedDirs[rel]; !ok {
			p.visitedDirs[rel] = DirMeta{}
			added = append(added, rel)
		}
	}
	if len(added) > 0 {
		p.stateDirty.Store(true)
		for _, rel := range added {
			p.setVisitedTreeLocked(rel, DirMeta{})
		}
	}
	p.mu.Unlock()
}

func (p *Proxy) removeVisitedSubtree(rel string) {
	if rel == "" {
		return
	}
	p.mu.Lock()
	changed := false
	prefix := rel + "/"
	for k := range p.visitedDirs {
		if k == rel || strings.HasPrefix(k, prefix) {
			delete(p.visitedDirs, k)
			changed = true
		}
	}
	if changed {
		p.stateDirty.Store(true)
		p.rebuildTreeLocked()
	}
	p.mu.Unlock()
}

func (p *Proxy) renameVisitedSubtree(oldRel, newRel string) {
	if oldRel == "" || oldRel == newRel {
		return
	}
	p.mu.Lock()
	changed := false
	prefix := oldRel + "/"
	updates := map[string]DirMeta{}
	for k, v := range p.visitedDirs {
		if k == oldRel || strings.HasPrefix(k, prefix) {
			nk := newRel + strings.TrimPrefix(k, oldRel)
			updates[nk] = v
			delete(p.visitedDirs, k)
			changed = true
		}
	}
	for k, v := range updates {
		p.visitedDirs[k] = v
	}
	if changed {
		p.stateDirty.Store(true)
		p.rebuildTreeLocked()
	}
	p.mu.Unlock()
}

func (p *Proxy) offlineEntry(rel string) (Entry, bool) {
	p.mu.RLock()
	e, ok := p.tree[rel]
	p.mu.RUnlock()
	if ok {
		e.Rel = rel
	}
	return e, ok
}

func (p *Proxy) loadState() {
	data, err := os.ReadFile(p.cfg.StateFile)
	if err != nil {
		return
	}
	var st savedState
	if err := json.Unmarshal(data, &st); err != nil {
		p.log.Printf("cannot parse state file: %v", err)
		return
	}
	if st.VisitedDirs != nil {
		p.visitedDirs = st.VisitedDirs
	}
	if st.RemoteStats != nil {
		p.statsMu.Lock()
		p.remoteStats = st.RemoteStats
		p.statsMu.Unlock()
	}
}

func (p *Proxy) saveState() {
	if !p.stateDirty.Swap(false) {
		return
	}
	p.mu.RLock()
	st := savedState{VisitedDirs: make(map[string]DirMeta, len(p.visitedDirs))}
	for k, v := range p.visitedDirs {
		st.VisitedDirs[k] = v
	}
	p.mu.RUnlock()
	p.statsMu.RLock()
	st.RemoteStats = p.remoteStats
	p.statsMu.RUnlock()
	data, err := json.Marshal(st)
	if err != nil {
		return
	}
	tmp := p.cfg.StateFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		p.log.Printf("save state: %v", err)
		return
	}
	if err := os.Rename(tmp, p.cfg.StateFile); err != nil {
		p.log.Printf("save state rename: %v", err)
	}
}

func (p *Proxy) stateLoop() {
	t := time.NewTicker(p.cfg.StateSaveInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			p.saveState()
			return
		case <-t.C:
			p.saveState()
		}
	}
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
