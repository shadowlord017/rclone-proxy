package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const runtimeSubdir = "rclone-proxy"

// InstanceDescriptor is written by a running daemon to the per-user runtime
// directory. It lets the CLI map absolute paths to the right control socket
// without any hard-coded mount points or instance names.
type InstanceDescriptor struct {
	Instance string `json:"instance"`
	Mount    string `json:"mount"`
	Socket   string `json:"socket"`
	PID      int    `json:"pid"`
}

func runtimeDir() string {
	if d := os.Getenv("XDG_RUNTIME_DIR"); d != "" {
		return d
	}
	return fmt.Sprintf("/run/user/%d", os.Getuid())
}

func runtimeStateDir() string {
	return filepath.Join(runtimeDir(), runtimeSubdir)
}

func defaultSocketPath(instance string) string {
	return filepath.Join(runtimeStateDir(), instance+".sock")
}

func descriptorPath(instance string) string {
	return filepath.Join(runtimeStateDir(), instance+".json")
}

func validateInstanceName(name string) error {
	if name == "" {
		return fmt.Errorf("instance name must not be empty")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("invalid instance name %q", name)
	}
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return fmt.Errorf("invalid character %q in instance name %q (allowed: letters, digits, '-', '_', '.')", r, name)
	}
	return nil
}

// writeInstanceDescriptor atomically publishes the running instance so that
// CLI commands can discover it. The file lives in $XDG_RUNTIME_DIR and is not
// persistent state.
func writeInstanceDescriptor(cfg Config) (string, error) {
	mount, err := filepath.Abs(cfg.Mount)
	if err != nil {
		return "", err
	}
	socket, err := filepath.Abs(cfg.Socket)
	if err != nil {
		return "", err
	}
	desc := InstanceDescriptor{
		Instance: cfg.Instance,
		Mount:    filepath.Clean(mount),
		Socket:   filepath.Clean(socket),
		PID:      os.Getpid(),
	}
	if err := os.MkdirAll(runtimeStateDir(), 0700); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(desc, "", "  ")
	if err != nil {
		return "", err
	}
	data = append(data, '\n')
	path := descriptorPath(cfg.Instance)
	tmp := fmt.Sprintf("%s.tmp-%d", path, os.Getpid())
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return path, nil
}

// removeInstanceDescriptor removes the descriptor only if it still belongs to
// this process, so an overlapping restarted daemon does not lose its file.
func removeInstanceDescriptor(path string, pid int) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var desc InstanceDescriptor
	if err := json.Unmarshal(data, &desc); err != nil {
		return
	}
	if desc.PID != pid {
		return
	}
	_ = os.Remove(path)
}

// loadInstanceDescriptors returns valid descriptors sorted by instance name.
func loadInstanceDescriptors() []InstanceDescriptor {
	entries, err := os.ReadDir(runtimeStateDir())
	if err != nil {
		return nil
	}
	var descs []InstanceDescriptor
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(runtimeStateDir(), e.Name()))
		if err != nil {
			continue
		}
		var d InstanceDescriptor
		if err := json.Unmarshal(data, &d); err != nil {
			continue
		}
		if d.Instance == "" || d.Mount == "" || d.Socket == "" {
			continue
		}
		if validateInstanceName(d.Instance) != nil {
			continue
		}
		descs = append(descs, d)
	}
	sort.Slice(descs, func(i, j int) bool { return descs[i].Instance < descs[j].Instance })
	return descs
}

// liveInstanceDescriptors returns descriptors whose control socket still
// exists. Dead instances are silently ignored.
func liveInstanceDescriptors() []InstanceDescriptor {
	descs := loadInstanceDescriptors()
	live := descs[:0]
	for _, d := range descs {
		if st, err := os.Stat(d.Socket); err == nil && st.Mode()&os.ModeSocket != 0 {
			live = append(live, d)
		}
	}
	return live
}

// relativeToMount returns the slash-separated path of absPath relative to
// mount, or false if absPath is not inside mount.
func relativeToMount(mount, absPath string) (string, bool) {
	m := filepath.Clean(mount)
	p, err := filepath.Abs(absPath)
	if err != nil {
		return "", false
	}
	p = filepath.Clean(p)
	rel, err := filepath.Rel(m, p)
	if err != nil {
		return "", false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	if rel == "." {
		return "", true
	}
	return filepath.ToSlash(rel), true
}

// findDescriptorForPath selects the instance with the longest mount prefix
// matching absPath.
func findDescriptorForPath(absPath string, descs []InstanceDescriptor) (InstanceDescriptor, string, bool) {
	var best InstanceDescriptor
	bestRel := ""
	bestLen := -1
	for _, d := range descs {
		rel, ok := relativeToMount(d.Mount, absPath)
		if !ok {
			continue
		}
		mountLen := len(filepath.Clean(d.Mount))
		if mountLen > bestLen {
			best = d
			bestRel = rel
			bestLen = mountLen
		}
	}
	if bestLen < 0 {
		return InstanceDescriptor{}, "", false
	}
	return best, bestRel, true
}

func findDescriptorBySocket(socket string, descs []InstanceDescriptor) (InstanceDescriptor, bool) {
	abs, err := filepath.Abs(socket)
	if err != nil {
		return InstanceDescriptor{}, false
	}
	abs = filepath.Clean(abs)
	for _, d := range descs {
		if filepath.Clean(d.Socket) == abs {
			return d, true
		}
	}
	return InstanceDescriptor{}, false
}
