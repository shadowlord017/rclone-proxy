package main

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateInstanceName(t *testing.T) {
	valid := []string{"private", "remote-private", "archive-shadowlord", "work_1", "a.b"}
	for _, name := range valid {
		if err := validateInstanceName(name); err != nil {
			t.Errorf("validateInstanceName(%q) = %v, want nil", name, err)
		}
	}
	invalid := []string{"", ".", "..", "a/b", "with space", "nonascii-ü", "a:b"}
	for _, name := range invalid {
		if err := validateInstanceName(name); err == nil {
			t.Errorf("validateInstanceName(%q) = nil, want error", name)
		}
	}
}

func TestDefaultRuntimePaths(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", dir)

	wantDir := filepath.Join(dir, "rclone-proxy")
	if got := runtimeStateDir(); got != wantDir {
		t.Fatalf("runtimeStateDir() = %q, want %q", got, wantDir)
	}
	if got, want := defaultSocketPath("work"), filepath.Join(wantDir, "work.sock"); got != want {
		t.Fatalf("defaultSocketPath() = %q, want %q", got, want)
	}
	if got, want := descriptorPath("work"), filepath.Join(wantDir, "work.json"); got != want {
		t.Fatalf("descriptorPath() = %q, want %q", got, want)
	}
}

func TestWriteLoadAndRemoveDescriptor(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	cfg := Config{
		Instance: "moscow-shadowlord",
		Mount:    filepath.Join(t.TempDir(), "mnt"),
		Socket:   defaultSocketPath("moscow-shadowlord"),
	}
	path, err := writeInstanceDescriptor(cfg)
	if err != nil {
		t.Fatalf("writeInstanceDescriptor: %v", err)
	}

	descs := loadInstanceDescriptors()
	if len(descs) != 1 {
		t.Fatalf("got %d descriptors, want 1", len(descs))
	}
	got := descs[0]
	if got.Instance != cfg.Instance || got.Mount != cfg.Mount || got.Socket != cfg.Socket || got.PID != os.Getpid() {
		t.Fatalf("unexpected descriptor: %+v", got)
	}

	// A descriptor for a dead process must survive removeInstanceDescriptor.
	removeInstanceDescriptor(path, os.Getpid()+12345)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("descriptor removed for foreign pid: %v", err)
	}
	removeInstanceDescriptor(path, os.Getpid())
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("descriptor not removed: %v", err)
	}
}

func TestLoadInstanceDescriptorsIgnoresInvalidEntries(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	dir := runtimeStateDir()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bad.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "incomplete.json"), []byte(`{"instance":"x"}`), 0600); err != nil {
		t.Fatal(err)
	}
	good, _ := json.Marshal(InstanceDescriptor{Instance: "good", Mount: "/mnt/good", Socket: "/tmp/good.sock", PID: 1})
	if err := os.WriteFile(filepath.Join(dir, "good.json"), good, 0600); err != nil {
		t.Fatal(err)
	}

	descs := loadInstanceDescriptors()
	if len(descs) != 1 || descs[0].Instance != "good" {
		t.Fatalf("got descriptors %+v, want only good", descs)
	}
}

func TestLiveInstanceDescriptorsFiltersMissingSockets(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	dir := runtimeStateDir()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}

	liveSock := filepath.Join(dir, "live.sock")
	ln, err := net.Listen("unix", liveSock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	for _, d := range []InstanceDescriptor{
		{Instance: "live", Mount: "/mnt/live", Socket: liveSock, PID: 1},
		{Instance: "dead", Mount: "/mnt/dead", Socket: filepath.Join(dir, "dead.sock"), PID: 2},
	} {
		data, _ := json.Marshal(d)
		if err := os.WriteFile(descriptorPath(d.Instance), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	descs := liveInstanceDescriptors()
	if len(descs) != 1 || descs[0].Instance != "live" {
		t.Fatalf("got descriptors %+v, want live only", descs)
	}
}

func TestFindDescriptorForPathUsesLongestMount(t *testing.T) {
	descs := []InstanceDescriptor{
		{Instance: "parent", Mount: "/mnt/data", Socket: "/run/parent.sock"},
		{Instance: "nested", Mount: "/mnt/data/private", Socket: "/run/nested.sock"},
		{Instance: "sibling", Mount: "/mnt/data2", Socket: "/run/sibling.sock"},
	}

	tests := []struct {
		path string
		want string
		rel  string
		ok   bool
	}{
		{"/mnt/data/file.txt", "parent", "file.txt", true},
		{"/mnt/data/private/photo.jpg", "nested", "photo.jpg", true},
		{"/mnt/data/private", "nested", "", true},
		{"/mnt/data/private2/file", "parent", "private2/file", true},
		{"/mnt/data2/x", "sibling", "x", true},
		{"/mnt/other/x", "", "", false},
	}
	for _, tc := range tests {
		d, rel, ok := findDescriptorForPath(tc.path, descs)
		if ok != tc.ok || d.Instance != tc.want || rel != tc.rel {
			t.Errorf("findDescriptorForPath(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.path, d.Instance, rel, ok, tc.want, tc.rel, tc.ok)
		}
	}
}

func TestRelativeToMountBoundary(t *testing.T) {
	if _, ok := relativeToMount("/mnt/data", "/mnt/data2/file"); ok {
		t.Fatal("path with a shared prefix but outside the mount must not match")
	}
	rel, ok := relativeToMount("/mnt/data", "/mnt/data/a/b c")
	if !ok || rel != "a/b c" {
		t.Fatalf("got rel=%q ok=%v, want a/b c", rel, ok)
	}
}

func TestFindDescriptorBySocket(t *testing.T) {
	socketDir := t.TempDir()
	sock := filepath.Join(socketDir, "work.sock")
	descs := []InstanceDescriptor{
		{Instance: "work", Mount: "/mnt/work", Socket: sock},
		{Instance: "other", Mount: "/mnt/other", Socket: filepath.Join(socketDir, "other.sock")},
	}
	d, ok := findDescriptorBySocket(sock, descs)
	if !ok || d.Instance != "work" {
		t.Fatalf("got (%+v, %v), want work", d, ok)
	}
	if _, ok := findDescriptorBySocket(filepath.Join(socketDir, "missing.sock"), descs); ok {
		t.Fatal("unexpected match for unknown socket")
	}
}
