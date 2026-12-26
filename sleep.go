package main

import (
	"os"
	"time"

	"github.com/godbus/dbus/v5"
)

func (p *Proxy) startSleepIntegration() {
	if p.cfg.NoDBus {
		p.log.Printf("logind sleep integration disabled (--no-dbus)")
		return
	}
	conn, err := dbus.SystemBus()
	if err != nil {
		p.log.Printf("cannot connect to system bus for sleep integration: %v", err)
		return
	}
	if err := conn.AddMatchSignal(
		dbus.WithMatchInterface("org.freedesktop.login1.Manager"),
		dbus.WithMatchMember("PrepareForSleep"),
		dbus.WithMatchObjectPath("/org/freedesktop/login1"),
	); err != nil {
		p.log.Printf("cannot subscribe to PrepareForSleep: %v", err)
		return
	}
	ch := make(chan *dbus.Signal, 16)
	conn.Signal(ch)
	p.acquireInhibitor(conn)
	go func() {
		for {
			select {
			case <-p.stopCh:
				return
			case sig, ok := <-ch:
				if !ok {
					return
				}
				if sig == nil || sig.Name != "org.freedesktop.login1.Manager.PrepareForSleep" || len(sig.Body) == 0 {
					continue
				}
				start, ok := sig.Body[0].(bool)
				if !ok {
					continue
				}
				if start {
					p.log.Printf("PrepareForSleep(true): switching to offline mode before freeze")
					p.forcedOffline.Store(true)
					p.updateOnline()
					p.scanCache()
					p.scanPin()
					_ = p.flushVisited(1500 * time.Millisecond)
					if p.waitRemoteIdle(1500 * time.Millisecond) {
						p.log.Printf("all remote operations finished before sleep")
					} else {
						p.log.Printf("warning: %d remote operation(s) still active before sleep; aborting backing", p.remoteCount())
						p.abortBackingForSleep()
						if p.waitRemoteIdle(1500 * time.Millisecond) {
							p.log.Printf("remote operations finished after backing abort")
						} else {
							p.log.Printf("warning: %d remote operation(s) still active after backing abort", p.remoteCount())
						}
					}
					p.releaseInhibitor()
				} else {
					p.log.Printf("PrepareForSleep(false): resuming, re-probing remote")
					p.forcedOffline.Store(false)
					p.probeOnce()
					p.acquireInhibitor(conn)
				}
			}
		}
	}()
}

func (p *Proxy) acquireInhibitor(conn *dbus.Conn) {
	p.sleepMu.Lock()
	defer p.sleepMu.Unlock()
	if p.inhibit != nil {
		return
	}
	obj := conn.Object("org.freedesktop.login1", "/org/freedesktop/login1")
	call := obj.Call("org.freedesktop.login1.Manager.Inhibit", 0,
		"sleep", "rclone-proxy", "Prepare offline cache before system sleep", "delay")
	if call.Err != nil {
		p.log.Printf("cannot acquire logind sleep delay inhibitor: %v", call.Err)
		return
	}
	var fd dbus.UnixFD
	if err := call.Store(&fd); err != nil {
		p.log.Printf("cannot store logind inhibitor fd: %v", err)
		return
	}
	p.inhibit = os.NewFile(uintptr(fd), "logind-sleep-inhibit")
	p.log.Printf("acquired logind sleep delay inhibitor (fd=%d)", int(fd))
}

func (p *Proxy) releaseInhibitor() {
	p.sleepMu.Lock()
	defer p.sleepMu.Unlock()
	if p.inhibit != nil {
		_ = p.inhibit.Close()
		p.inhibit = nil
		p.log.Printf("released logind sleep delay inhibitor")
	}
}
