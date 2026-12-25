package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

func (p *Proxy) Run() error {
	if err := os.MkdirAll(p.cfg.Mount, 0755); err != nil {
		return err
	}
	ln, err := p.startControl()
	if err != nil {
		return err
	}
	defer func() {
		ln.Close()
		_ = os.Remove(p.cfg.Socket)
	}()
	descPath, err := writeInstanceDescriptor(p.cfg)
	if err != nil {
		return err
	}
	defer removeInstanceDescriptor(descPath, os.Getpid())

	p.probeOnce()

	sec := time.Second
	opts := &fs.Options{
		AttrTimeout:     &sec,
		EntryTimeout:    &sec,
		NullPermissions: true,
		MountOptions: fuse.MountOptions{
			AllowOther: p.cfg.AllowOther,
			FsName:     "rclone-proxy:" + p.cfg.Instance,
			Name:       "rclone-proxy",
		},
	}
	if p.cfg.AllowOther {
		opts.MountOptions.Options = append(opts.MountOptions.Options, "default_permissions")
	}
	root := &Node{p: p}
	server, err := fs.Mount(p.cfg.Mount, root, opts)
	if err != nil {
		return err
	}
	p.log.Printf("mounted %s (backing %s, online=%v)", p.cfg.Mount, p.cfg.Backing, p.isOnline())

	go p.probeLoop()
	go p.scanLoop()
	go p.stateLoop()
	go p.statsLoop()
	p.startSleepIntegration()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
	p.log.Printf("shutting down")
	close(p.stopCh)
	p.saveState()
	p.releaseInhibitor()
	_ = server.Unmount()
	server.Wait()
	return nil
}
