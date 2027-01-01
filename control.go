package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"
)

type ControlRequest struct {
	Cmd   string `json:"cmd"`
	Path  string `json:"path,omitempty"`
	Force bool   `json:"force,omitempty"`
}

type ControlResponse struct {
	OK      bool   `json:"ok"`
	Error   string `json:"error,omitempty"`
	Message string `json:"message,omitempty"`
	Data    any    `json:"data,omitempty"`
}

type Status struct {
	Instance       string       `json:"instance"`
	Online         bool         `json:"online"`
	ProbeOK        bool         `json:"probe_ok"`
	BackingMounted bool         `json:"backing_mounted"`
	ForcedOffline  bool         `json:"forced_offline"`
	Recovering     bool         `json:"recovering"`
	CacheFiles     int          `json:"cache_files"`
	CacheComplete  int          `json:"cache_complete"`
	PinnedEntries  int          `json:"pinned_entries"`
	VisitedDirs    int          `json:"visited_dirs"`
	ActiveRemote   int          `json:"active_remote_ops"`
	RemoteTotal    int64        `json:"remote_ops_total"`
	State          string       `json:"state"`
	ProbeDown      bool         `json:"probe_down"`
	ProbeFailures  int32        `json:"probe_failures"`
	WakingOps      int32        `json:"waking_ops"`
	OpenWritable   int32        `json:"open_writable"`
	WakeTimeout    string       `json:"wake_timeout"`
	CacheBytes     int64        `json:"cache_logical_bytes"`
	PinnedBytes    int64        `json:"pinned_logical_bytes"`
	RemoteStats    *RemoteStats `json:"remote_stats,omitempty"`
	CacheVFS       string       `json:"cache_vfs"`
	CacheMeta      string       `json:"cache_meta"`
	PinDir         string       `json:"pin_dir"`
}

func (p *Proxy) status() Status {
	p.mu.RLock()
	cacheN, completeN := len(p.cacheFiles), 0
	for _, e := range p.cacheFiles {
		if e.Complete {
			completeN++
		}
	}
	st := Status{
		Instance:       p.cfg.Instance,
		Online:         p.isOnline(),
		ProbeOK:        p.probeOK.Load(),
		BackingMounted: p.backingMounted.Load(),
		ForcedOffline:  p.forcedOffline.Load(),
		Recovering:     p.recovering.Load(),
		CacheFiles:     cacheN,
		CacheComplete:  completeN,
		PinnedEntries:  len(p.pinEntries),
		VisitedDirs:    int(p.visited.Count()),
		CacheVFS:       p.cfg.CacheVFS,
		CacheMeta:      p.cfg.CacheMeta,
		PinDir:         p.cfg.PinDir,
	}
	p.mu.RUnlock()
	st.ActiveRemote = p.remoteCount()
	st.RemoteTotal = p.remoteTotal.Load()
	st.State = "online"
	if p.forcedOffline.Load() {
		st.State = "forced-offline"
	} else if p.recovering.Load() {
		st.State = "recovering"
	} else if !p.isOnline() {
		st.State = "offline"
	} else if p.waking.Load() > 0 {
		st.State = "waking"
	}
	st.ProbeDown = p.probeDown.Load()
	st.ProbeFailures = p.probeFailures.Load()
	st.WakingOps = p.waking.Load()
	st.OpenWritable = p.openWritable.Load()
	st.WakeTimeout = p.wakeTimeout().String()
	p.statsMu.RLock()
	if p.remoteStats != nil {
		rs := *p.remoteStats
		st.RemoteStats = &rs
	}
	p.statsMu.RUnlock()
	p.mu.RLock()
	for _, e := range p.cacheFiles {
		st.CacheBytes += e.Size
	}
	for _, e := range p.pinEntries {
		if !e.IsDir {
			st.PinnedBytes += e.Size
		}
	}
	p.mu.RUnlock()
	return st
}

func (p *Proxy) setForcedOffline(v bool) {
	p.forcedOffline.Store(v)
	if v {
		_ = p.flushVisited(1500 * time.Millisecond)
		p.scanCache()
		p.scanPin()
	}
	p.updateOnline()
}

func netDialUnix(socket string) (net.Conn, error) {
	return net.Dial("unix", socket)
}

func (p *Proxy) startControl() (net.Listener, error) {
	_ = os.Remove(p.cfg.Socket)
	ln, err := net.Listen("unix", p.cfg.Socket)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(p.cfg.Socket, 0600)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.handleControlConn(conn)
		}
	}()
	return ln, nil
}

func (p *Proxy) handleControlConn(conn net.Conn) {
	defer conn.Close()
	dec := json.NewDecoder(bufio.NewReader(conn))
	var req ControlRequest
	if err := dec.Decode(&req); err != nil {
		_ = json.NewEncoder(conn).Encode(ControlResponse{OK: false, Error: err.Error()})
		return
	}
	var resp ControlResponse
	switch req.Cmd {
	case "ping":
		resp = ControlResponse{OK: true, Message: "pong"}
	case "status":
		resp = ControlResponse{OK: true, Data: p.status()}
	case "usage":
		u := p.usage()
		resp = ControlResponse{OK: true, Message: formatUsage(u)}
	case "offline":
		p.setForcedOffline(true)
		resp = ControlResponse{OK: true, Message: "offline mode enabled", Data: p.status()}
	case "online":
		p.setForcedOffline(false)
		p.probeOnce()
		msg := "online mode enabled"
		if !p.isOnline() {
			msg = "forced offline disabled, but backing/remote is not available yet"
		}
		resp = ControlResponse{OK: true, Message: msg, Data: p.status()}
	case "refresh":
		p.scanCache()
		p.scanPin()
		resp = ControlResponse{OK: true, Message: "rescanned cache and pin store", Data: p.status()}
	case "pin":
		if req.Path == "" {
			resp = ControlResponse{OK: false, Error: "path is required"}
			break
		}
		sum, err := p.Pin(req.Path, req.Force)
		if err != nil {
			resp = ControlResponse{OK: false, Error: err.Error()}
			break
		}
		resp = ControlResponse{OK: true, Message: sum.Message, Data: sum}
	case "unpin":
		if err := p.Unpin(req.Path); err != nil {
			resp = ControlResponse{OK: false, Error: err.Error()}
			break
		}
		resp = ControlResponse{OK: true, Message: fmt.Sprintf("unpinned %s", req.Path)}
	case "list":
		items := p.ListPinned()
		resp = ControlResponse{OK: true, Data: items}
	default:
		resp = ControlResponse{OK: false, Error: "unknown command: " + req.Cmd}
	}
	_ = json.NewEncoder(conn).Encode(resp)
}
