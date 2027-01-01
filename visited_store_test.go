package main

import (
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func testVisitedProxy(t *testing.T) *Proxy {
	t.Helper()
	logger := log.New(io.Discard, "", 0)
	dir := t.TempDir()
	store, err := openVisitedStore(filepath.Join(dir, "state.db"), logger)
	if err != nil {
		t.Fatalf("openVisitedStore: %v", err)
	}
	t.Cleanup(store.Close)
	p := &Proxy{
		cfg: Config{
			StateFile: filepath.Join(dir, "state.db"),
		},
		log:             logger,
		cacheFiles:      map[string]Entry{},
		pinEntries:      map[string]Entry{},
		cacheChildren:   map[string][]string{},
		pinChildren:     map[string][]string{},
		derivedDirs:     map[string]struct{}{},
		derivedChildren: map[string]map[string]struct{}{},
		visited:         store,
		stopCh:          make(chan struct{}),
		remoteIdle:      make(chan struct{}),
	}
	close(p.remoteIdle)
	return p
}

func TestVisitedStoreRecordFlushAndLookup(t *testing.T) {
	p := testVisitedProxy(t)
	mod := time.Unix(1700000000, 123456789)
	p.recordVisitedDir("Photo/2026/December", syscall.S_IFDIR|0750, mod)
	p.recordVisitedDirs([]string{"Archive", "Photos", "Photo/2026"})
	p.recordVisitedDirs([]string{"Archive", "Photos"}) // duplicates are ignored
	if err := p.visited.Flush(5 * time.Second); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := p.visited.Count(); got != 5 {
		t.Fatalf("Count() = %d, want 5", got)
	}

	dm, ok := p.visited.LookupDir("Photo/2026/December")
	if !ok || dm.Mode != syscall.S_IFDIR|0750 || dm.ModTime != mod.UnixNano() {
		t.Fatalf("LookupDir(Photo/2026/December) = %+v, %v", dm, ok)
	}
	if _, ok := p.visited.LookupDir("Photo/2026/January"); ok {
		t.Fatal("unexpected lookup hit for unknown directory")
	}
	root, err := p.visited.ListChildren("")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"Archive", "Photo", "Photos"}; !reflect.DeepEqual(root, want) {
		t.Fatalf("root children = %v, want %v", root, want)
	}
	photo, err := p.visited.ListChildren("Photo/2026")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"December"}; !reflect.DeepEqual(photo, want) {
		t.Fatalf("Photo/2026 children = %v, want %v", photo, want)
	}
}

func TestVisitedStoreRemoveAndRenameSubtree(t *testing.T) {
	p := testVisitedProxy(t)
	p.recordVisitedDirs([]string{"a", "a/b", "a/b/c", "a/d", "keep"})
	if err := p.visited.Flush(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	p.visited.RenameSubtree("a", "renamed")
	if _, ok := p.visited.LookupDir("a/b/c"); ok {
		t.Fatal("old path still present after rename")
	}
	if names, _ := p.visited.ListChildren("renamed/b"); !reflect.DeepEqual(names, []string{"c"}) {
		t.Fatalf("renamed/b children = %v, want [c]", names)
	}
	if _, ok := p.visited.LookupDir("renamed/d"); !ok {
		t.Fatal("renamed/d missing")
	}

	p.visited.RemoveSubtree("renamed/b")
	if names, _ := p.visited.ListChildren("renamed"); !reflect.DeepEqual(names, []string{"d"}) {
		t.Fatalf("renamed children after remove = %v, want [d]", names)
	}
	if _, ok := p.visited.LookupDir("renamed/b"); ok {
		t.Fatal("removed directory still present")
	}
	if _, ok := p.visited.LookupDir("keep"); !ok {
		t.Fatal("unrelated directory was removed")
	}
}

func TestOfflineViewMergesVisitedCacheAndPin(t *testing.T) {
	p := testVisitedProxy(t)
	p.forcedOffline.Store(true)
	p.online.Store(false)
	p.cacheFiles = map[string]Entry{
		"Photo/cached.jpg": {Rel: "Photo/cached.jpg", Mode: syscall.S_IFREG | 0644, Size: 10, Cached: true, Complete: true},
	}
	p.pinEntries = map[string]Entry{
		"Docs":           {Rel: "Docs", IsDir: true, Mode: syscall.S_IFDIR | 0755, Pinned: true},
		"Docs/pin.txt":   {Rel: "Docs/pin.txt", Mode: syscall.S_IFREG | 0644, Size: 3, Pinned: true},
		"Photo/pin2.jpg": {Rel: "Photo/pin2.jpg", Mode: syscall.S_IFREG | 0644, Size: 20, Pinned: true},
	}
	p.cacheChildren = buildChildIndex(p.cacheFiles)
	p.pinChildren = buildChildIndex(p.pinEntries)
	p.recordVisitedDirs([]string{"Photo", "Photo/2026", "Archive/old"})
	if err := p.visited.Flush(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	root, errno := p.readDir("")
	if errno != 0 {
		t.Fatalf("readDir(root) errno=%v", errno)
	}
	if got, want := dirNames(root), []string{"Archive", "Docs", "Photo"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("root entries = %v, want %v", got, want)
	}
	photo, errno := p.readDir("Photo")
	if errno != 0 {
		t.Fatalf("readDir(Photo) errno=%v", errno)
	}
	if got, want := dirNames(photo), []string{"2026", "cached.jpg", "pin2.jpg"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Photo entries = %v, want %v", got, want)
	}
	docs, errno := p.readDir("Docs")
	if errno != 0 {
		t.Fatalf("readDir(Docs) errno=%v", errno)
	}
	if got, want := dirNames(docs), []string{"pin.txt"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Docs entries = %v, want %v", got, want)
	}

	if e, ok := p.offlineEntry("Photo/2026"); !ok || !e.IsDir {
		t.Fatalf("offlineEntry(Photo/2026) = %+v, %v", e, ok)
	}
	if e, ok := p.offlineEntry("Photo/cached.jpg"); !ok || e.IsDir || !e.Cached {
		t.Fatalf("offlineEntry(cached) = %+v, %v", e, ok)
	}
	pinEntry, ok := p.offlineEntry("Docs/pin.txt")
	if !ok || !pinEntry.Pinned || pinEntry.Size != 3 {
		t.Fatalf("offlineEntry(pin) = %+v, %v", pinEntry, ok)
	}
	if _, ok := p.offlineEntry("Photo/missing"); ok {
		t.Fatal("unexpected offline entry for missing file")
	}
	if _, errno := p.readDir("Photo/cached.jpg"); errno != syscall.ENOTDIR {
		t.Fatalf("readDir(file) errno=%v, want ENOTDIR", errno)
	}
	if _, errno := p.readDir("Missing"); errno != syscall.ENOENT {
		t.Fatalf("readDir(missing) errno=%v, want ENOENT", errno)
	}
}

func dirNames(entries []fuse.DirEntry) []string {
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name)
	}
	return names
}

func TestVisitedStoreQueueBackpressure(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	store, err := openVisitedStore(filepath.Join(t.TempDir(), "state.db"), logger)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.maxPendingEntries = 2
	store.maxPendingBytes = 1 << 20
	store.batchEntries = 2

	done := make(chan struct{})
	go func() {
		store.Record("a/b", DirMeta{})
		store.Record("a/c", DirMeta{})
		// Queue is full; this call must block until the writer takes a batch.
		store.Record("a/d", DirMeta{})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		store.mu.Lock()
		pending := len(store.pending)
		store.mu.Unlock()
		t.Fatalf("Record blocked with queue %d", pending)
	}
	if err := store.Flush(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"a/b", "a/c", "a/d"} {
		if _, ok := store.LookupDir(rel); !ok {
			t.Fatalf("missing %q after backpressure flush", rel)
		}
	}
}

func TestVisitedStoreQuarantinesCorruptAndLegacyJSON(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	dir := t.TempDir()

	corrupt := filepath.Join(dir, "corrupt.db")
	if err := os.WriteFile(corrupt, []byte("not a bolt database at all"), 0600); err != nil {
		t.Fatal(err)
	}
	store, err := openVisitedStore(corrupt, logger)
	if err != nil {
		t.Fatalf("open corrupted store: %v", err)
	}
	store.Close()
	entries, _ := os.ReadDir(dir)
	foundBackup := false
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "corrupt.db.corrupt-") {
			foundBackup = true
		}
	}
	if !foundBackup {
		t.Fatalf("corrupt database was not quarantined: %v", entries)
	}

	legacyDir := t.TempDir()
	legacy := filepath.Join(legacyDir, "state.json")
	if err := os.WriteFile(legacy, []byte(`{"visited_dirs":{"a":{"mode":1}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	store, err = openVisitedStore(legacy, logger)
	if err != nil {
		t.Fatalf("open legacy JSON path: %v", err)
	}
	store.Close()
	entries, _ = os.ReadDir(legacyDir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "state.json.corrupt-") {
			t.Fatalf("legacy JSON should be discarded, not quarantined: %s", e.Name())
		}
	}
}

func TestRemoteStatsFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.json")
	want := &RemoteStats{Updated: 123, Total: 1000, Used: 400, Free: 600}
	if err := saveRemoteStatsFile(path, want); err != nil {
		t.Fatal(err)
	}
	got, err := loadRemoteStatsFile(path)
	if err != nil || got == nil || *got != *want {
		t.Fatalf("loadRemoteStatsFile = %+v, %v; want %+v", got, err, want)
	}
	if missing, err := loadRemoteStatsFile(filepath.Join(t.TempDir(), "missing.json")); err != nil || missing != nil {
		t.Fatalf("missing stats file = %+v, %v; want nil, nil", missing, err)
	}
}

func refreshDerivedIndex(p *Proxy) {
	p.cacheChildren = buildChildIndex(p.cacheFiles)
	p.pinChildren = buildChildIndex(p.pinEntries)
	p.derivedDirs, p.derivedChildren = buildDerivedIndex(p.cacheFiles, p.pinEntries)
}

func TestOfflineViewWithoutVisitedUsesCacheAndPin(t *testing.T) {
	p := &Proxy{
		log:             log.New(io.Discard, "", 0),
		cacheFiles:      map[string]Entry{},
		pinEntries:      map[string]Entry{},
		cacheChildren:   map[string][]string{},
		pinChildren:     map[string][]string{},
		derivedDirs:     map[string]struct{}{},
		derivedChildren: map[string]map[string]struct{}{},
		stopCh:          make(chan struct{}),
		remoteIdle:      make(chan struct{}),
	}
	close(p.remoteIdle)
	p.online.Store(false)
	p.forcedOffline.Store(true)
	p.cacheFiles["Photo/2026/cached.jpg"] = Entry{Rel: "Photo/2026/cached.jpg", Mode: syscall.S_IFREG | 0644, Size: 10, Cached: true, Complete: true}
	p.pinEntries["Docs/pin.txt"] = Entry{Rel: "Docs/pin.txt", Mode: syscall.S_IFREG | 0644, Size: 3, Pinned: true}
	refreshDerivedIndex(p)

	root, errno := p.readDir("")
	if errno != 0 {
		t.Fatalf("readDir(root) errno=%v", errno)
	}
	if got, want := dirNames(root), []string{"Docs", "Photo"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("root entries = %v, want %v (derived dirs)", got, want)
	}
	photo, errno := p.readDir("Photo")
	if errno != 0 || !reflect.DeepEqual(dirNames(photo), []string{"2026"}) {
		t.Fatalf("readDir(Photo) = %v errno=%v, want [2026]", dirNames(photo), errno)
	}
	year, errno := p.readDir("Photo/2026")
	if errno != 0 || !reflect.DeepEqual(dirNames(year), []string{"cached.jpg"}) {
		t.Fatalf("readDir(Photo/2026) = %v errno=%v, want [cached.jpg]", dirNames(year), errno)
	}
	docs, errno := p.readDir("Docs")
	if errno != 0 || !reflect.DeepEqual(dirNames(docs), []string{"pin.txt"}) {
		t.Fatalf("readDir(Docs) = %v errno=%v, want [pin.txt]", dirNames(docs), errno)
	}
	if e, ok := p.offlineEntry("Photo/2026"); !ok || !e.IsDir {
		t.Fatalf("offlineEntry(Photo/2026) = %+v, %v; want derived dir", e, ok)
	}
	if e, ok := p.offlineEntry("Photo/2026/cached.jpg"); !ok || e.IsDir || !e.Cached {
		t.Fatalf("offlineEntry(cached) = %+v, %v", e, ok)
	}
	if _, ok := p.offlineEntry("Empty/never/cached"); ok {
		t.Fatal("unexpected offline entry for directory with no cache/pin entries")
	}
	if _, errno := p.readDir("Empty"); errno != syscall.ENOENT {
		t.Fatalf("readDir(Empty) errno=%v, want ENOENT", errno)
	}
}

func TestNewProxyVisitedDisabledDoesNotCreateStateFile(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		Mount:     filepath.Join(dir, "mnt"),
		Backing:   filepath.Join(dir, "backing"),
		CacheVFS:  filepath.Join(dir, "vfs"),
		CacheMeta: filepath.Join(dir, "vfsMeta"),
		PinDir:    filepath.Join(dir, "pinned"),
		StateFile: filepath.Join(dir, "state.db"),
		StatsFile: filepath.Join(dir, "stats.json"),
		Socket:    filepath.Join(dir, "run", "proxy.sock"),
		Instance:  "test",
		Visited:   false,
	}
	p, err := NewProxy(cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	defer p.closeVisited()
	if _, err := os.Stat(cfg.StateFile); !os.IsNotExist(err) {
		t.Fatalf("state database created with --visited=false: %v", err)
	}
	if p.visited != nil {
		t.Fatal("visited store opened with --visited=false")
	}
}
