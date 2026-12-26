package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	childrenBucket  = "children"
	metaBucket      = "meta"
	schemaKey       = "schema"
	statsKey        = "remote_stats"
	schemaVersion   = "1"
	dirMetaSize     = 12
	visitedBatchEnt = 4096
	visitedBatchInt = 1 * time.Second
)

// visitedStore is the persistent offline directory skeleton. It keeps one
// bbolt bucket keyed by "parent\x00name" and accepts updates through a
// bounded write-behind queue, so hot FUSE paths never wait on disk (except
// when the queue is full or an explicit flush is requested).
type visitedStore struct {
	db   *bolt.DB
	path string
	log  *log.Logger

	maxPendingEntries int
	maxPendingBytes   int
	batchEntries      int
	batchInterval     time.Duration

	mu           sync.Mutex
	cond         *sync.Cond
	pending      map[string]DirMeta
	pendingBytes int
	known        map[uint64]struct{}
	closed       bool

	wakeCh  chan struct{}
	flushCh chan chan error
	stopCh  chan struct{}
	doneCh  chan struct{}
	flushMu sync.Mutex

	count atomic.Int64

	errMu      sync.Mutex
	lastErr    error
	lastErrLog time.Time
	degraded   atomic.Bool
	dropped    atomic.Int64
}

func openVisitedStore(statePath string, logger *log.Logger) (*visitedStore, error) {
	if err := os.MkdirAll(filepath.Dir(statePath), 0700); err != nil {
		return nil, err
	}
	db, err := openOrQuarantineBolt(statePath, logger)
	if err != nil {
		return nil, err
	}
	s := &visitedStore{
		db:                db,
		path:              statePath,
		log:               logger,
		maxPendingEntries: 32768,
		maxPendingBytes:   8 << 20,
		batchEntries:      visitedBatchEnt,
		batchInterval:     visitedBatchInt,
		pending:           map[string]DirMeta{},
		known:             map[uint64]struct{}{},
		wakeCh:            make(chan struct{}, 1),
		flushCh:           make(chan chan error),
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
	}
	s.cond = sync.NewCond(&s.mu)

	if err := s.initBuckets(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.loadKnown(); err != nil {
		_ = db.Close()
		return nil, err
	}
	go s.run()
	return s, nil
}

func openOrQuarantineBolt(statePath string, logger *log.Logger) (*bolt.DB, error) {
	opts := &bolt.Options{Timeout: 2 * time.Second, InitialMmapSize: 64 << 20}
	db, err := bolt.Open(statePath, 0600, opts)
	if err == nil {
		return db, nil
	}
	if _, statErr := os.Stat(statePath); statErr != nil {
		return nil, err
	}

	// Old releases stored a JSON state file at this path. It is intentionally
	// discarded: visited directories are rebuildable from online scans.
	if looksLikeJSON(statePath) {
		if logger != nil {
			logger.Printf("discarding legacy JSON state %s: %v", statePath, err)
		}
		if rmErr := os.Remove(statePath); rmErr != nil {
			return nil, rmErr
		}
	} else {
		backup := fmt.Sprintf("%s.corrupt-%s", statePath, time.Now().Format("20060102-150405"))
		if logger != nil {
			logger.Printf("state database %s cannot be opened (%v); moving to %s", statePath, err, backup)
		}
		if renameErr := os.Rename(statePath, backup); renameErr != nil {
			return nil, fmt.Errorf("open state database: %w (quarantine rename: %v)", err, renameErr)
		}
	}
	return bolt.Open(statePath, 0600, opts)
}

func looksLikeJSON(statePath string) bool {
	f, err := os.Open(statePath)
	if err != nil {
		return false
	}
	defer f.Close()
	var b [64]byte
	n, _ := f.Read(b[:])
	for _, c := range b[:n] {
		switch c {
		case ' ', '\t', '\r', '\n':
			continue
		case '{':
			return true
		default:
			return false
		}
	}
	return false
}

func (s *visitedStore) initBuckets() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists([]byte(childrenBucket)); err != nil {
			return err
		}
		mb, err := tx.CreateBucketIfNotExists([]byte(metaBucket))
		if err != nil {
			return err
		}
		if v := mb.Get([]byte(schemaKey)); v != nil && string(v) != schemaVersion {
			return fmt.Errorf("unsupported state schema %q", string(v))
		}
		return mb.Put([]byte(schemaKey), []byte(schemaVersion))
	})
}

func (s *visitedStore) loadKnown() error {
	return s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			rel, ok := relFromDirKey(k)
			if !ok {
				continue
			}
			s.known[hashPath(rel)] = struct{}{}
			s.count.Add(1)
		}
		return nil
	})
}

func (s *visitedStore) Count() int64 {
	if s == nil {
		return 0
	}
	return s.count.Load()
}

func (s *visitedStore) Dropped() int64 {
	if s == nil {
		return 0
	}
	return s.dropped.Load()
}

func (s *visitedStore) reportError(err error) {
	if s == nil || err == nil {
		return
	}
	s.degraded.Store(true)
	s.errMu.Lock()
	s.lastErr = err
	logNow := time.Since(s.lastErrLog) > 30*time.Second
	if logNow {
		s.lastErrLog = time.Now()
	}
	s.errMu.Unlock()
	if logNow && s.log != nil {
		s.log.Printf("visited state error: %v", err)
	}
}

func (s *visitedStore) clearError() {
	if s == nil {
		return
	}
	s.degraded.Store(false)
	s.errMu.Lock()
	s.lastErr = nil
	s.errMu.Unlock()
}

func dirKey(parent, name string) []byte {
	key := make([]byte, len(parent)+1+len(name))
	copy(key, parent)
	key[len(parent)] = 0
	copy(key[len(parent)+1:], name)
	return key
}

func dirKeyPrefix(parent string) []byte {
	key := make([]byte, len(parent)+1)
	copy(key, parent)
	key[len(parent)] = 0
	return key
}

func dirKeyForRel(rel string) []byte {
	parent := path.Dir(rel)
	if parent == "." {
		parent = ""
	}
	return dirKey(parent, path.Base(rel))
}

func relFromDirKey(key []byte) (string, bool) {
	i := bytes.IndexByte(key, 0)
	if i < 0 || i == len(key)-1 {
		return "", false
	}
	parent := string(key[:i])
	name := string(key[i+1:])
	if strings.ContainsRune(name, '/') {
		return "", false
	}
	return joinRel(parent, name), true
}

func encodeDirMeta(dm DirMeta) []byte {
	var b [dirMetaSize]byte
	binary.LittleEndian.PutUint32(b[0:4], dm.Mode)
	binary.LittleEndian.PutUint64(b[4:12], uint64(dm.ModTime))
	return b[:]
}

func decodeDirMeta(v []byte) (DirMeta, bool) {
	if len(v) != dirMetaSize {
		return DirMeta{}, false
	}
	return DirMeta{
		Mode:    binary.LittleEndian.Uint32(v[0:4]),
		ModTime: int64(binary.LittleEndian.Uint64(v[4:12])),
	}, true
}

func (s *visitedStore) Record(rel string, dm DirMeta) {
	if s == nil || rel == "" {
		return
	}
	s.RecordMany([]string{rel}, map[string]DirMeta{rel: dm})
}

// RecordMany enqueues directories not yet present in the index. Duplicate
// calls for known directories are cheap and do not touch bbolt.
func (s *visitedStore) RecordMany(rels []string, metas map[string]DirMeta) {
	if s == nil || len(rels) == 0 {
		return
	}
	h := hashPath
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	added := 0
	for _, rel := range rels {
		if rel == "" {
			continue
		}
		dm := DirMeta{}
		if metas != nil {
			dm = metas[rel]
		}
		// Ensure ancestors exist too, matching the old in-memory tree
		// behavior: a deep directory is visible offline even if only it was
		// recorded first.
		for p := rel; p != ""; {
			hh := h(p)
			if _, ok := s.known[hh]; ok {
				if p == rel && (dm.Mode != 0 || dm.ModTime != 0) {
					if old, ok := s.pending[p]; ok {
						if dm.Mode != 0 {
							old.Mode = dm.Mode
						}
						if dm.ModTime != 0 {
							old.ModTime = dm.ModTime
						}
						s.pending[p] = old
					}
				}
				break
			}
			s.known[hh] = struct{}{}
			if p == rel {
				s.pending[p] = dm
			} else {
				s.pending[p] = DirMeta{}
			}
			s.pendingBytes += len(p) + 32
			added++
			parent := path.Dir(p)
			if parent == "." {
				break
			}
			p = parent
		}
	}
	if added == 0 {
		s.mu.Unlock()
		return
	}
	s.count.Add(int64(added))
	full := len(s.pending) >= s.maxPendingEntries || s.pendingBytes >= s.maxPendingBytes
	atBatch := len(s.pending) >= s.batchEntries
	s.mu.Unlock()

	if atBatch {
		select {
		case s.wakeCh <- struct{}{}:
		default:
		}
	}
	if !full {
		return
	}

	// Backpressure: wait until the writer takes the pending batch away.
	s.mu.Lock()
	for !s.closed && (len(s.pending) >= s.maxPendingEntries || s.pendingBytes >= s.maxPendingBytes) {
		select {
		case s.wakeCh <- struct{}{}:
		default:
		}
		s.cond.Wait()
	}
	s.mu.Unlock()
}

func (s *visitedStore) hasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending) > 0
}

func (s *visitedStore) shouldFlush() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending) >= s.batchEntries ||
		len(s.pending) >= s.maxPendingEntries ||
		s.pendingBytes >= s.maxPendingBytes
}

func (s *visitedStore) takePending() map[string]DirMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	batch := s.pending
	s.pending = map[string]DirMeta{}
	s.pendingBytes = 0
	s.cond.Broadcast()
	return batch
}

func (s *visitedStore) writeBatch(batch map[string]DirMeta) error {
	if len(batch) == 0 {
		return nil
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return fmt.Errorf("missing %s bucket", childrenBucket)
		}
		for rel, dm := range batch {
			if err := b.Put(dirKeyForRel(rel), encodeDirMeta(dm)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		// The batch was dropped by the failed transaction; allow these paths to
		// be enqueued again if a later scan succeeds.
		s.mu.Lock()
		for rel := range batch {
			delete(s.known, hashPath(rel))
		}
		s.mu.Unlock()
		s.count.Add(-int64(len(batch)))
		s.dropped.Add(int64(len(batch)))
		s.reportError(err)
		return err
	}
	s.clearError()
	return nil
}

func (s *visitedStore) flushPending() error {
	return s.writeBatch(s.takePending())
}

func (s *visitedStore) run() {
	ticker := time.NewTicker(s.batchInterval)
	defer ticker.Stop()
	defer close(s.doneCh)
	for {
		select {
		case <-s.stopCh:
			if err := s.flushPending(); err != nil {
				s.reportError(err)
			}
			return
		case req := <-s.flushCh:
			req <- s.flushPending()
		case <-s.wakeCh:
			if s.shouldFlush() {
				if err := s.flushPending(); err != nil {
					s.reportError(err)
				}
			}
		case <-ticker.C:
			if s.hasPending() {
				if err := s.flushPending(); err != nil {
					s.reportError(err)
				}
			}
		}
	}
}

// Flush writes all pending records and returns when the write completed or
// the timeout expired.
func (s *visitedStore) Flush(timeout time.Duration) error {
	if s == nil {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	req := make(chan error, 1)
	select {
	case s.flushCh <- req:
	case <-s.stopCh:
		return fmt.Errorf("visited store is closed")
	case <-time.After(timeout):
		return fmt.Errorf("timeout waiting for visited store flush slot")
	}
	if timeout <= 0 {
		return <-req
	}
	select {
	case err := <-req:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("timeout flushing visited state")
	}
}

func (s *visitedStore) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()
	close(s.stopCh)
	<-s.doneCh
	_ = s.db.Close()
}

func (s *visitedStore) LookupDir(rel string) (DirMeta, bool) {
	if s == nil || rel == "" {
		return DirMeta{}, false
	}
	var dm DirMeta
	var ok bool
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		v := b.Get(dirKeyForRel(rel))
		if v == nil {
			return nil
		}
		d, valid := decodeDirMeta(v)
		if !valid {
			return fmt.Errorf("invalid dir metadata for %q", rel)
		}
		dm = d
		ok = true
		return nil
	})
	if err != nil {
		s.reportError(err)
		return DirMeta{}, false
	}
	return dm, ok
}

// ListChildren returns direct child directory names for parent, sorted.
func (s *visitedStore) ListChildren(parent string) ([]string, error) {
	if s == nil {
		return nil, nil
	}
	var names []string
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		prefix := dirKeyPrefix(parent)
		c := b.Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if len(v) != dirMetaSize {
				continue
			}
			name := string(k[len(prefix):])
			if name != "" {
				names = append(names, name)
			}
		}
		return nil
	})
	if err != nil {
		s.reportError(err)
		return nil, err
	}
	return names, nil
}

// WalkDirs visits descendants of root (or root itself when includeRoot is true).
func (s *visitedStore) WalkDirs(root string, includeRoot bool, fn func(rel string, dm DirMeta) error) error {
	if s == nil {
		return nil
	}
	return s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		if includeRoot && root != "" {
			if v := b.Get(dirKeyForRel(root)); v != nil {
				dm, _ := decodeDirMeta(v)
				if err := fn(root, dm); err != nil {
					return err
				}
			}
		}
		stack := []string{root}
		for len(stack) > 0 {
			parent := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			prefix := dirKeyPrefix(parent)
			c := b.Cursor()
			var children []string
			for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
				if len(v) != dirMetaSize {
					continue
				}
				name := string(k[len(prefix):])
				if name == "" {
					continue
				}
				child := joinRel(parent, name)
				dm, _ := decodeDirMeta(v)
				if err := fn(child, dm); err != nil {
					return err
				}
				children = append(children, child)
			}
			stack = append(stack, children...)
		}
		return nil
	})
}

func (s *visitedStore) RemoveSubtree(rel string) {
	if s == nil || rel == "" {
		return
	}
	_ = s.Flush(5 * time.Second)
	var removed []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		if err := b.Delete(dirKeyForRel(rel)); err != nil {
			return err
		}
		removed = append(removed, rel)
		stack := []string{rel}
		for len(stack) > 0 {
			parent := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			prefix := dirKeyPrefix(parent)
			c := b.Cursor()
			type item struct {
				key   []byte
				child string
			}
			var items []item
			for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
				if len(v) != dirMetaSize {
					continue
				}
				kc := append([]byte(nil), k...)
				child := joinRel(parent, string(k[len(prefix):]))
				items = append(items, item{key: kc, child: child})
			}
			for _, it := range items {
				if err := b.Delete(it.key); err != nil {
					return err
				}
				removed = append(removed, it.child)
				stack = append(stack, it.child)
			}
		}
		return nil
	})
	if err != nil {
		s.reportError(err)
		return
	}
	s.mu.Lock()
	for _, rel := range removed {
		if _, ok := s.known[hashPath(rel)]; ok {
			delete(s.known, hashPath(rel))
			s.count.Add(-1)
		}
	}
	s.mu.Unlock()
}

func (s *visitedStore) RenameSubtree(oldRel, newRel string) {
	if s == nil || oldRel == "" || newRel == "" || oldRel == newRel {
		return
	}
	_ = s.Flush(5 * time.Second)
	type moved struct {
		oldRel string
		newRel string
		dm     DirMeta
	}
	var items []moved
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(childrenBucket))
		if b == nil {
			return nil
		}
		rootVal := b.Get(dirKeyForRel(oldRel))
		if rootVal == nil {
			return nil
		}
		rootDM, _ := decodeDirMeta(rootVal)
		items = append(items, moved{oldRel: oldRel, newRel: newRel, dm: rootDM})
		stack := []string{oldRel}
		for len(stack) > 0 {
			parent := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			prefix := dirKeyPrefix(parent)
			c := b.Cursor()
			var children []string
			for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
				if len(v) != dirMetaSize {
					continue
				}
				name := string(k[len(prefix):])
				child := joinRel(parent, name)
				dm, _ := decodeDirMeta(v)
				suffix := strings.TrimPrefix(child, oldRel)
				items = append(items, moved{oldRel: child, newRel: newRel + suffix, dm: dm})
				children = append(children, child)
			}
			stack = append(stack, children...)
		}
		for _, it := range items {
			if err := b.Delete(dirKeyForRel(it.oldRel)); err != nil {
				return err
			}
		}
		for _, it := range items {
			if err := b.Put(dirKeyForRel(it.newRel), encodeDirMeta(it.dm)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.reportError(err)
		return
	}
	s.mu.Lock()
	for _, it := range items {
		delete(s.known, hashPath(it.oldRel))
		s.known[hashPath(it.newRel)] = struct{}{}
	}
	s.mu.Unlock()
}

func (s *visitedStore) SaveRemoteStats(rs *RemoteStats) error {
	if s == nil || rs == nil {
		return nil
	}
	data, err := json.Marshal(rs)
	if err != nil {
		return err
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		mb := tx.Bucket([]byte(metaBucket))
		if mb == nil {
			return fmt.Errorf("missing %s bucket", metaBucket)
		}
		return mb.Put([]byte(statsKey), data)
	})
	if err != nil {
		s.reportError(err)
	}
	return err
}

func (s *visitedStore) LoadRemoteStats() (*RemoteStats, error) {
	if s == nil {
		return nil, nil
	}
	var rs *RemoteStats
	err := s.db.View(func(tx *bolt.Tx) error {
		mb := tx.Bucket([]byte(metaBucket))
		if mb == nil {
			return nil
		}
		v := mb.Get([]byte(statsKey))
		if v == nil {
			return nil
		}
		var out RemoteStats
		if err := json.Unmarshal(v, &out); err != nil {
			return err
		}
		rs = &out
		return nil
	})
	if err != nil {
		s.reportError(err)
		return nil, err
	}
	return rs, nil
}

// buildChildIndex maps each parent path to its sorted direct child names.
func buildChildIndex(entries map[string]Entry) map[string][]string {
	idx := make(map[string][]string)
	for rel := range entries {
		if rel == "" {
			continue
		}
		parent := path.Dir(rel)
		if parent == "." {
			parent = ""
		}
		idx[parent] = append(idx[parent], path.Base(rel))
	}
	for k := range idx {
		sort.Strings(idx[k])
	}
	return idx
}
