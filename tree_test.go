package main

import (
	"syscall"
	"testing"
	"time"
)

func testTreeProxy() *Proxy {
	return &Proxy{
		visitedDirs: map[string]DirMeta{},
		cacheFiles:  map[string]Entry{},
		pinEntries:  map[string]Entry{},
		tree:        map[string]Entry{"": {Rel: "", IsDir: true, Mode: syscall.S_IFDIR | 0755}},
		children:    map[string][]string{},
	}
}

func TestRecordVisitedDirUpdatesTreeIncrementally(t *testing.T) {
	p := testTreeProxy()
	mod := time.Unix(1700000000, 0)

	p.recordVisitedDir("Photo/2026/December", syscall.S_IFDIR|0750, mod)

	for _, rel := range []string{"Photo", "Photo/2026", "Photo/2026/December"} {
		e, ok := p.tree[rel]
		if !ok || !e.IsDir {
			t.Fatalf("tree[%q] = %+v, ok=%v; want directory", rel, e, ok)
		}
	}
	if got := p.tree["Photo/2026/December"]; got.Mode != syscall.S_IFDIR|0750 || !got.ModTime.Equal(mod) {
		t.Fatalf("visited dir metadata = mode %o mod %v", got.Mode, got.ModTime)
	}
	if got := p.children[""]; len(got) != 1 || got[0] != "Photo" {
		t.Fatalf("root children = %v, want [Photo]", got)
	}
	if got := p.children["Photo"]; len(got) != 1 || got[0] != "2026" {
		t.Fatalf("Photo children = %v, want [2026]", got)
	}

	// Adding a sibling keeps the child list sorted.
	p.recordVisitedDir("Archive", 0, time.Time{})
	p.recordVisitedDir("Photos", 0, time.Time{})
	if got := p.children[""]; len(got) != 3 || got[0] != "Archive" || got[1] != "Photo" || got[2] != "Photos" {
		t.Fatalf("root children = %v, want sorted [Archive Photo Photos]", got)
	}
}

func TestRecordVisitedDirsUpdatesTreeIncrementally(t *testing.T) {
	p := testTreeProxy()
	p.recordVisitedDirs([]string{"a/b/c", "a/b/d", "a/e", ""})
	p.recordVisitedDirs([]string{"a/b/c", "a/e"})

	for _, rel := range []string{"a", "a/b", "a/b/c", "a/b/d", "a/e"} {
		if e, ok := p.tree[rel]; !ok || !e.IsDir {
			t.Fatalf("tree[%q] = %+v, ok=%v; want directory", rel, e, ok)
		}
	}
	if got := p.children["a/b"]; len(got) != 2 || got[0] != "c" || got[1] != "d" {
		t.Fatalf("a/b children = %v, want [c d]", got)
	}
}

func TestIncrementalTreeMatchesRebuild(t *testing.T) {
	p := testTreeProxy()
	mod := time.Unix(1700000000, 0)
	p.recordVisitedDir("one/two", syscall.S_IFDIR|0755, mod)
	p.recordVisitedDirs([]string{"one/three", "four"})

	tree := p.tree
	children := p.children
	p.rebuildTreeLocked()
	if len(tree) != len(p.tree) {
		t.Fatalf("tree sizes differ: incremental %d, rebuilt %d", len(tree), len(p.tree))
	}
	for rel, e := range p.tree {
		got, ok := tree[rel]
		if !ok || got.Rel != e.Rel || got.IsDir != e.IsDir || got.Mode != e.Mode {
			t.Fatalf("tree[%q] differs: incremental %+v, rebuilt %+v", rel, got, e)
		}
	}
	for parent, names := range p.children {
		got := children[parent]
		if len(got) != len(names) {
			t.Fatalf("children[%q] = %v, rebuilt %v", parent, got, names)
		}
		for i := range names {
			if got[i] != names[i] {
				t.Fatalf("children[%q] = %v, rebuilt %v", parent, got, names)
			}
		}
	}
}

func TestEntriesEqual(t *testing.T) {
	a := map[string]Entry{"x": {Rel: "x", Size: 1}}
	b := map[string]Entry{"x": {Rel: "x", Size: 1}}
	if !entriesEqual(a, b) {
		t.Fatal("equal maps reported different")
	}
	b["x"] = Entry{Rel: "x", Size: 2}
	if entriesEqual(a, b) {
		t.Fatal("different maps reported equal")
	}
	b = map[string]Entry{"y": {Rel: "y"}}
	if entriesEqual(a, b) {
		t.Fatal("maps with different keys reported equal")
	}
}
