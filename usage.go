package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

type RemoteStats struct {
	Updated int64  `json:"updated"`
	Total   uint64 `json:"total"`
	Used    uint64 `json:"used"`
	Free    uint64 `json:"free"`
}

type FSStats struct {
	Path  string `json:"path"`
	Total uint64 `json:"total"`
	Used  uint64 `json:"used"`
	Free  uint64 `json:"free"`
	Avail uint64 `json:"avail"`
}

type Usage struct {
	Instance    string       `json:"instance"`
	State       string       `json:"state"`
	Remote      *RemoteStats `json:"remote,omitempty"`
	Local       FSStats      `json:"vfscache"`
	CacheFiles  int          `json:"cache_files"`
	CacheBytes  int64        `json:"cache_logical_bytes"`
	PinnedFiles int          `json:"pinned_files"`
	PinnedDirs  int          `json:"pinned_dirs"`
	PinnedBytes int64        `json:"pinned_logical_bytes"`
}

func (p *Proxy) triggerStats() {
	select {
	case p.statsCh <- struct{}{}:
	default:
	}
}

func (p *Proxy) statsLoop() {
	t := time.NewTicker(p.cfg.StatsInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-p.statsCh:
			if p.isOnline() {
				p.refreshRemoteStats()
			}
		case <-t.C:
			if p.isOnline() {
				p.refreshRemoteStats()
			}
		}
	}
}

func (p *Proxy) refreshRemoteStats() {
	if p.cfg.Remote == "" || p.cfg.RcloneConfig == "" {
		return
	}
	p.statsRefreshMu.Lock()
	if p.statsRefreshing {
		p.statsRefreshMu.Unlock()
		return
	}
	p.statsRefreshing = true
	p.statsRefreshMu.Unlock()
	defer func() {
		p.statsRefreshMu.Lock()
		p.statsRefreshing = false
		p.statsRefreshMu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.StatsTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "rclone", "about", p.cfg.Remote, "--json",
		"--config", p.cfg.RcloneConfig,
		"--contimeout", "3s",
		"--timeout", p.cfg.StatsTimeout.String(),
		"--retries", "1", "--low-level-retries", "1")
	out, err := cmd.Output()
	if err != nil {
		return
	}
	var r struct {
		Total uint64 `json:"total"`
		Used  uint64 `json:"used"`
		Free  uint64 `json:"free"`
	}
	if json.Unmarshal(out, &r) != nil || r.Total == 0 {
		return
	}
	rs := &RemoteStats{Updated: time.Now().Unix(), Total: r.Total, Used: r.Used, Free: r.Free}
	p.statsMu.Lock()
	p.remoteStats = rs
	p.statsMu.Unlock()
	if p.visited != nil {
		if err := p.visited.SaveRemoteStats(rs); err != nil {
			p.log.Printf("save remote stats: %v", err)
		}
	}
}

func (p *Proxy) fillStatfs(out *fuse.StatfsOut) {
	p.statsMu.RLock()
	rs := p.remoteStats
	p.statsMu.RUnlock()
	const bs = 4096
	if rs != nil && rs.Total > 0 {
		out.Blocks = rs.Total / bs
		out.Bfree = rs.Free / bs
		out.Bavail = rs.Free / bs
		out.Files = 1_000_000_000
		out.Ffree = 1_000_000_000
		out.Bsize = bs
		out.Frsize = bs
		out.NameLen = 255
		return
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(p.cfg.PinDir, &st); err == nil {
		out.FromStatfsT(&st)
	}
}

func (p *Proxy) usage() Usage {
	u := Usage{Instance: p.cfg.Instance}
	if p.forcedOffline.Load() {
		u.State = "forced-offline"
	} else if !p.isOnline() {
		u.State = "offline"
	} else if p.waking.Load() > 0 {
		u.State = "waking"
	} else {
		u.State = "online"
	}
	p.statsMu.RLock()
	if p.remoteStats != nil {
		rs := *p.remoteStats
		u.Remote = &rs
	}
	p.statsMu.RUnlock()
	var lst syscall.Statfs_t
	if syscall.Statfs(p.cfg.PinDir, &lst) == nil {
		u.Local = FSStats{
			Path:  p.cfg.PinDir,
			Total: lst.Blocks * uint64(lst.Bsize),
			Free:  lst.Bfree * uint64(lst.Bsize),
			Avail: lst.Bavail * uint64(lst.Bsize),
		}
		u.Local.Used = u.Local.Total - u.Local.Free
	}
	p.mu.RLock()
	for _, e := range p.cacheFiles {
		u.CacheFiles++
		u.CacheBytes += e.Size
	}
	for _, e := range p.pinEntries {
		if e.IsDir {
			u.PinnedDirs++
		} else {
			u.PinnedFiles++
			u.PinnedBytes += e.Size
		}
	}
	p.mu.RUnlock()
	return u
}

func formatUsage(u Usage) string {
	s := fmt.Sprintf("instance=%s state=%s\n", u.Instance, u.State)
	if u.Remote != nil {
		s += fmt.Sprintf("remote: total=%s used=%s free=%s (updated %s)\n",
			humanBytes(u.Remote.Total), humanBytes(u.Remote.Used), humanBytes(u.Remote.Free),
			time.Unix(u.Remote.Updated, 0).Format(time.RFC3339))
	} else {
		s += "remote: unknown (no rclone about data yet)\n"
	}
	s += fmt.Sprintf("vfscache: total=%s used=%s free=%s\n",
		humanBytes(u.Local.Total), humanBytes(u.Local.Used), humanBytes(u.Local.Free))
	s += fmt.Sprintf("cache: %d files, logical %s\n", u.CacheFiles, humanBytes(uint64(max64(u.CacheBytes, 0))))
	s += fmt.Sprintf("pinned: %d files/%d dirs, logical %s\n", u.PinnedFiles, u.PinnedDirs, humanBytes(uint64(max64(u.PinnedBytes, 0))))
	return s
}

func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	units := "KMGTPE"
	if exp >= len(units) {
		exp = len(units) - 1
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), units[exp])
}
