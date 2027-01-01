package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	argv := os.Args[1:]
	cmd := argv[0]
	args := argv[1:]
	if filepath.Base(os.Args[0]) == "rclone-pin" {
		known := map[string]bool{
			"pin": true, "unpin": true, "sync": true, "list": true,
			"status": true, "usage": true, "offline": true, "online": true, "refresh": true,
			"help": true, "-h": true, "--help": true,
		}
		found := -1
		for i, a := range argv {
			if known[a] {
				found = i
				break
			}
		}
		if found >= 0 {
			cmd = argv[found]
			args = append(append([]string{}, argv[:found]...), argv[found+1:]...)
		} else {
			cmd = "pin"
			args = argv
		}
	}
	var err error
	switch cmd {
	case "daemon":
		err = cmdDaemon(args)
	case "ctl":
		err = cmdCtl(args)
	case "pin", "unpin", "sync", "list", "status", "usage", "offline", "online", "refresh":
		err = cmdShortcut(cmd, args)
	case "version":
		fmt.Println("rclone-proxy", version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `Usage:
  rclone-proxy daemon [flags]
  rclone-proxy ctl [--socket PATH] <status|usage|offline|online|refresh|pin|unpin|sync|list> [path]
  rclone-proxy pin|unpin|sync|list|status|usage|offline|online|refresh [--socket PATH] [path]

A running daemon publishes a descriptor in $XDG_RUNTIME_DIR/rclone-proxy/<instance>.json
and its control socket at $XDG_RUNTIME_DIR/rclone-proxy/<instance>.sock by default.
The shortcut commands use an absolute path below a running instance's mount point
to select the instance automatically. Use --socket (or RCLONE_PROXY_SOCKET) with a
path relative to the mount to bypass discovery.
`)
}

func cmdDaemon(args []string) error {
	fsFlags := flag.NewFlagSet("daemon", flag.ExitOnError)
	var cfg Config
	fsFlags.StringVar(&cfg.Mount, "mount", "", "public mount point")
	fsFlags.StringVar(&cfg.Backing, "backing", "", "hidden rclone backing mount point")
	fsFlags.StringVar(&cfg.CacheVFS, "cache-vfs", "", "rclone VFS data cache dir for this remote")
	fsFlags.StringVar(&cfg.CacheMeta, "cache-meta", "", "rclone VFS metadata cache dir for this remote")
	fsFlags.StringVar(&cfg.PinDir, "pin-dir", "", "directory for pinned (permanent) files")
	fsFlags.StringVar(&cfg.StateFile, "state-file", "", "bbolt database path for optional visited directories")
	fsFlags.BoolVar(&cfg.Visited, "visited", false, "persist visited directories in the state database (optional)")
	fsFlags.StringVar(&cfg.StatsFile, "stats-file", "", "small JSON file with cached remote quota for df")
	fsFlags.StringVar(&cfg.Socket, "socket", "", "control unix socket (default: $XDG_RUNTIME_DIR/rclone-proxy/<instance>.sock)")
	fsFlags.StringVar(&cfg.ProbeAddr, "probe", "", "TCP address to probe for remote availability (host:port)")
	fsFlags.StringVar(&cfg.Instance, "instance", "", "instance name for logs, status, socket and discovery (default: base name of --mount)")
	fsFlags.StringVar(&cfg.Instance, "share", "", "deprecated alias for --instance")
	fsFlags.IntVar(&cfg.UID, "uid", os.Getuid(), "uid to present on files")
	fsFlags.IntVar(&cfg.GID, "gid", os.Getgid(), "gid to present on files")
	fsFlags.BoolVar(&cfg.AllowOther, "allow-other", false, "mount with allow_other")
	fsFlags.BoolVar(&cfg.NoDBus, "no-dbus", false, "disable logind sleep inhibitor (for testing)")
	fsFlags.DurationVar(&cfg.ProbeInterval, "probe-interval", 2*time.Second, "availability probe interval")
	fsFlags.DurationVar(&cfg.ProbeTimeout, "probe-timeout", 3*time.Second, "TCP probe timeout")
	fsFlags.IntVar(&cfg.ProbeFailThreshold, "probe-failures", 3, "consecutive probe failures before offline")
	fsFlags.DurationVar(&cfg.WakeTimeout, "wake-timeout", 120*time.Second, "how long to retry online ops while NAS/HDD wakes")
	fsFlags.DurationVar(&cfg.WakeRetryInterval, "wake-retry-interval", 500*time.Millisecond, "initial retry interval while waiting for NAS/HDD")
	fsFlags.DurationVar(&cfg.FastEIOGrace, "fast-eio-grace", 10*time.Second, "how long fast EIO must persist before restarting the backing service")
	fsFlags.DurationVar(&cfg.RecoverTimeout, "recover-timeout", 120*time.Second, "how long to wait for the backing mount after restarting the backing service")
	fsFlags.StringVar(&cfg.Remote, "remote", "", "rclone remote for about/statfs, e.g. myremote:private")
	fsFlags.StringVar(&cfg.RcloneConfig, "rclone-config", "", "rclone config path")
	fsFlags.StringVar(&cfg.BackingService, "backing-service", "", "systemd user service to restart if backing rclone SMB session wedges")
	fsFlags.DurationVar(&cfg.StatsInterval, "stats-interval", 5*time.Minute, "remote usage refresh interval")
	fsFlags.DurationVar(&cfg.StatsTimeout, "stats-timeout", 10*time.Second, "rclone about timeout")
	fsFlags.DurationVar(&cfg.ScanInterval, "scan-interval", 15*time.Second, "cache metadata rescan interval")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	if cfg.Mount == "" || cfg.Backing == "" || cfg.CacheVFS == "" || cfg.CacheMeta == "" ||
		cfg.PinDir == "" {
		return fmt.Errorf("--mount, --backing, --cache-vfs, --cache-meta and --pin-dir are required")
	}
	if cfg.Instance == "" {
		cfg.Instance = filepath.Base(filepath.Clean(cfg.Mount))
	}
	if err := validateInstanceName(cfg.Instance); err != nil {
		return err
	}
	if cfg.Socket == "" {
		cfg.Socket = defaultSocketPath(cfg.Instance)
	}
	if cfg.StateFile == "" {
		cfg.StateFile = cfg.Socket + ".state.db"
	}
	if cfg.StatsFile == "" {
		base := strings.TrimSuffix(cfg.StateFile, ".db")
		base = strings.TrimSuffix(base, ".json")
		cfg.StatsFile = base + ".stats.json"
	}
	for _, p := range []*string{
		&cfg.Mount, &cfg.Backing, &cfg.CacheVFS, &cfg.CacheMeta,
		&cfg.PinDir, &cfg.Socket, &cfg.StateFile, &cfg.StatsFile,
	} {
		abs, err := filepath.Abs(*p)
		if err != nil {
			return err
		}
		*p = abs
	}
	if cfg.RcloneConfig != "" {
		abs, err := filepath.Abs(cfg.RcloneConfig)
		if err != nil {
			return err
		}
		cfg.RcloneConfig = abs
	}

	logger := log.New(os.Stderr, "rclone-proxy["+cfg.Instance+"] ", log.LstdFlags|log.Lmicroseconds)
	p, err := NewProxy(cfg, logger)
	if err != nil {
		return err
	}
	return p.Run()
}

func cmdShortcut(cmd string, args []string) error {
	fsFlags := flag.NewFlagSet(cmd, flag.ExitOnError)
	socket := fsFlags.String("socket", os.Getenv("RCLONE_PROXY_SOCKET"), "control socket")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	rest := fsFlags.Args()
	pathArg := ""
	if len(rest) > 0 {
		pathArg = rest[0]
	}
	return runShortcut(cmd, *socket, pathArg)
}

func runShortcut(cmd, socket, pathArg string) error {
	descs := liveInstanceDescriptors()
	pathAbs := pathArg != "" && filepath.IsAbs(pathArg)

	if socket == "" {
		if pathArg != "" {
			if !pathAbs {
				return fmt.Errorf("relative path %q requires --socket; pass an absolute path below a running proxy mount", pathArg)
			}
			d, rel, ok := findDescriptorForPath(pathArg, descs)
			if !ok {
				return fmt.Errorf("no running rclone-proxy instance mounts %q; start the instance or use --socket with a path relative to its mount", pathArg)
			}
			socket = d.Socket
			pathArg = rel
		} else {
			if len(descs) == 0 {
				return fmt.Errorf("no running rclone-proxy instances found in %s; use --socket", runtimeStateDir())
			}
			if len(descs) == 1 {
				socket = descs[0].Socket
			} else if cmd == "list" || cmd == "status" || cmd == "usage" {
				for _, d := range descs {
					fmt.Printf("== %s ==\n", d.Instance)
					if err := doCtl(d.Socket, cmd, "", false); err != nil {
						fmt.Println("error:", err)
					}
				}
				return nil
			} else {
				return fmt.Errorf("multiple rclone-proxy instances are running; use --socket")
			}
		}
	} else if pathAbs {
		if d, ok := findDescriptorBySocket(socket, descs); ok {
			rel, ok := relativeToMount(d.Mount, pathArg)
			if !ok {
				return fmt.Errorf("path %q is outside the mount %q of instance %q", pathArg, d.Mount, d.Instance)
			}
			pathArg = rel
		} else {
			return fmt.Errorf("cannot resolve absolute path %q for socket %q: no matching instance descriptor; pass a path relative to the mount", pathArg, socket)
		}
	}
	force := cmd == "sync"
	return doCtl(socket, cmd, pathArg, force)
}

func cmdCtl(args []string) error {
	fsFlags := flag.NewFlagSet("ctl", flag.ExitOnError)
	socket := fsFlags.String("socket", os.Getenv("RCLONE_PROXY_SOCKET"), "control socket")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	rest := fsFlags.Args()
	if len(rest) == 0 || *socket == "" {
		return fmt.Errorf("usage: rclone-proxy ctl --socket PATH <command> [path]")
	}
	cmd := rest[0]
	pathArg := ""
	if len(rest) > 1 {
		pathArg = rest[1]
		if filepath.IsAbs(pathArg) {
			descs := liveInstanceDescriptors()
			d, ok := findDescriptorBySocket(*socket, descs)
			if !ok {
				return fmt.Errorf("cannot resolve absolute path %q for socket %q: no matching instance descriptor; pass a path relative to the mount", pathArg, *socket)
			}
			rel, ok := relativeToMount(d.Mount, pathArg)
			if !ok {
				return fmt.Errorf("path %q is outside the mount %q of instance %q", pathArg, d.Mount, d.Instance)
			}
			pathArg = rel
		}
	}
	force := cmd == "sync"
	return doCtl(*socket, cmd, pathArg, force)
}

func doCtl(socket, cmd, pathArg string, force bool) error {
	if cmd == "sync" {
		cmd = "pin"
	}
	req := ControlRequest{Cmd: cmd, Path: pathArg, Force: force}
	conn, err := netDialUnix(socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return err
	}
	dec := json.NewDecoder(bufio.NewReader(conn))
	var resp ControlResponse
	if err := dec.Decode(&resp); err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("%s", resp.Error)
	}
	if resp.Message != "" {
		fmt.Print(resp.Message)
		if !strings.HasSuffix(resp.Message, "\n") {
			fmt.Println()
		}
	}
	if resp.Data != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(resp.Data); err != nil {
			return err
		}
	}
	return nil
}
