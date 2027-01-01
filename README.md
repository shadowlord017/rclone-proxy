# rclone-proxy

[![CI](https://github.com/shadowlord017/rclone-proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/shadowlord017/rclone-proxy/actions/workflows/ci.yml)

`rclone-proxy` is a user-space FUSE proxy that sits in front of a normal
`rclone mount --vfs-cache-mode full`. It keeps the benefits of rclone's VFS
cache (fast access to slow remotes, cached writes) and adds:

- **Offline access to the cache.** When the remote or the backing rclone
  process is unavailable, the proxy switches to read-only offline mode and
  serves files and directories already present in rclone's VFS cache and the
  pinned store, without blocking on the network.
- **Permanent pinning.** Files and directories can be pinned with
  `rclone-pin`. Pinned files are hard links to fully cached files in a
  separate directory, so rclone's VFS cache eviction cannot remove them.
- **Safe suspend/resume.** On systems with systemd-logind, the proxy holds a
  delay inhibitor for `sleep`, switches to offline before the kernel freezes
  user processes, waits for in-flight remote operations (restarting the
  backing service if necessary), and returns to online after resume. The
  public mount point stays mounted across suspend.
- **Recovery from a wedged SMB session.** If the backing rclone returns a
  sustained fast I/O error while the remote is reachable and the backing mount
  is alive, the proxy restarts the backing service and retries. Transient
  errors such as an SMB sharing violation during `rename` are retried first,
  and the backing service is not restarted while writable file handles are
  open.
- **Accurate `df`.** The proxy refreshes filesystem totals through
  `rclone about` and caches the last known values for offline use.

The project is generic: mounts, remote names, instance names, socket paths,
cache locations and probes are configured by the user at install time.

## Architecture

```text
remote (SMB, SFTP, WebDAV, ...)
      |
      v
rclone-proxy-backing@<instance>.service
  rclone mount --vfs-cache-mode full
  hidden backing mount point
      |
      v
rclone-proxy@<instance>.service (Go/FUSE)
  public mount point
      |
      +-- online:  requests go to the backing rclone (VFS cache, writes)
      +-- offline: metadata and file data come from the local VFS cache
                   and the pinned store (read-only)
```

The backing rclone and the proxy are separate systemd user services. The
proxy does not manage the remote configuration; it communicates with the
backing mount through its ordinary FUSE mount point and reads rclone's VFS
cache directories directly for offline mode.

## Requirements

- Linux with FUSE (`fusermount` or `fusermount3` for unmounting)
- rclone with `mount`, `about` and `lsd` subcommands
- systemd user manager and D-Bus logind for suspend integration and backing
  service restart (the daemon can run without them using `--no-dbus`, but
  then suspend integration and service recovery are disabled)
- Go 1.26 or newer to build from source

## Build and test

```bash
make build      # builds ./rclone-proxy
make test       # runs unit tests
make check      # gofmt check, go vet, go test -race
./rclone-proxy version
```

Version is injected through `-ldflags "-X main.version=..."`; the Makefile
uses `git describe` by default.

## Installation

### Gentoo

The ebuild is intended for a local overlay and installs only the binaries
(`/usr/bin/rclone-proxy` and the `/usr/bin/rclone-pin` symlink) plus
documentation. It installs no systemd units, neither system nor user.

### Manual installation

```bash
# System-wide installation (requires root), default PREFIX=/usr/local:
sudo make install

# Or per-user installation without root:
make install PREFIX="$HOME/.local"
```

`make install` installs `rclone-proxy` and the `rclone-pin` symlink only. It
does not install or enable service units and does not modify any existing
configuration.

## User services

Examples of systemd **user** units live in `examples/systemd/user/`:

- `rclone-proxy-backing@.service.example` — the backing rclone mount;
- `rclone-proxy@.service.example` — the proxy daemon.

They are templates: copy them to `~/.config/systemd/user/` without the
`.example` suffix, and create a per-instance environment file
`~/.config/rclone-proxy/<instance>.env` from
`examples/rclone-proxy.env.example`.

Each instance has an arbitrary name (`<instance>`), for example `work`,
`archive` or `private`. The same instance name is used for the service
instance, the environment file, the control socket and the runtime
discovery descriptor. Several instances can run at the same time, with
different remotes, mount points, caches and probes.

See [docs/systemd-user.md](docs/systemd-user.md) for a complete walkthrough.

No system-wide unit is provided or required: everything runs inside the
user's session and mounts under user-owned directories.

## Configuration and paths

The daemon takes explicit paths; nothing assumes a particular directory
layout. The important relationship is between the backing rclone and the
proxy:

- The backing rclone is started with `--cache-dir <VFS_CACHE_ROOT>`.
- For a remote and path such as `myremote:private`, rclone stores VFS data
  under `<VFS_CACHE_ROOT>/vfs/myremote/private` and VFS metadata under
  `<VFS_CACHE_ROOT>/vfsMeta/myremote/private`.
- The proxy receives these exact directories as `--cache-vfs` and
  `--cache-meta`. It uses them for offline listings, reads and range checks.
- `--pin-dir` stores pinned files and must be on persistent local storage.
  Pin files are hard links to VFS cache files when both directories are on
  the same filesystem; keep them on the same filesystem when possible to
  avoid copying data.
- `--state-file` is a bbolt database for the optional visited-directory
  skeleton and is only opened with `--visited` (default: disabled, no
  database file is created). Default path: `<socket>.state.db`.
- `--stats-file` is a small JSON file with the last known remote quota used
  by `df`; default: the state path with `.stats.json` appended. It is
  independent of visited-directory persistence.

Run `rclone-proxy daemon -h` for the full flag list.

### Runtime discovery

Every running daemon writes a small JSON descriptor to
`$XDG_RUNTIME_DIR/rclone-proxy/<instance>.json`:

```json
{
  "instance": "private",
  "mount": "/home/user/server/private",
  "socket": "/run/user/1000/rclone-proxy/private.sock",
  "pid": 12345
}
```

The descriptor is removed on clean shutdown. CLI commands use descriptors
to map an absolute path to the instance whose mount point contains it (the
longest matching mount prefix wins), and to iterate over instances for
`list`, `status` and `usage`. No mount path or instance name is hard-coded.

The default control socket is
`$XDG_RUNTIME_DIR/rclone-proxy/<instance>.sock`; `--socket` overrides it.
`RCLONE_PROXY_SOCKET` or `--socket` bypasses discovery and accepts a path
relative to the instance's mount point.

## CLI

`rclone-proxy` is the main binary; `rclone-pin` is a symlink to it and adds
shorter command forms.

```bash
# Pin a file or directory using an absolute path under a running mount:
rclone-pin pin /home/user/server/private/Photos/2026
rclone-pin pin /home/user/server/private/Docs/important.pdf

# List pinned entries for all running instances:
rclone-pin list

# Re-download changed files and refresh pinned copies:
rclone-pin sync /home/user/server/private/Photos/2026

# Remove a pin:
rclone-pin unpin /home/user/server/private/Docs/important.pdf

# Inspect state and usage (all instances):
rclone-pin status
rclone-pin usage

# Manual mode switch (debugging/maintenance):
rclone-pin offline
rclone-pin online
rclone-pin refresh

# Explicit socket with a path relative to the mount:
rclone-pin pin --socket /run/user/1000/rclone-proxy/private.sock Docs/important.pdf
```

## Behaviour

### Online mode

- Metadata operations and mutations are forwarded to the backing rclone.
- Reads and writes go through rclone's standard VFS cache.
- The proxy retries remote operations with backoff up to `--wake-timeout`
  so a slow-to-wake disk or remote can complete the request. If the budget
  is exhausted, the operation returns `EIO` instead of an empty or partial
  listing.
- While the backing mount is temporarily missing (for example during a backing
  service restart) but the remote probe is still up and offline was not
  forced, writes and opens wait for the backing mount to return instead of
  failing immediately with `EROFS`/`ENETDOWN`.
- Hard offline mode (read-only cached view with immediate `EROFS`/`ENETDOWN`
  for mutations) is entered after sustained probe failure
  (`--probe-failures`, default 3), a manual `offline` command, or
  `PrepareForSleep(true)`. A temporarily missing backing mount while the probe
  is still up is treated as a transient recovery state instead.

### Offline mode

- No network operations are performed.
- `readdir`/`ls` show cached files, pinned files, the parent directories
  needed to reach them, and — only with `--visited=true` — directories
  previously observed online.
- Unreachable files are not listed and return `ENOENT` immediately.
- Writes are rejected with `EROFS`; offline mode is intentionally read-only.
- Partially cached files expose only cached ranges; direct I/O is used so
  uncached holes are not silently zero-filled.

### Pinning

- Pinning downloads a file completely through the backing rclone and creates
  an atomic hard link in the pin directory.
- Pinning a directory walks its files and directories and pins every file.
- Pinned data survives VFS cache eviction because it lives outside rclone's
  cache directories.
- Online changes to a pinned file are picked up by a periodic scan and by
  `sync`.
- Deleting a file through the proxy also removes its pin copy.

### Suspend

- On startup the proxy acquires a logind `sleep` delay inhibitor.
- On `PrepareForSleep(true)` it switches to forced offline, rescans local
  metadata, waits for active remote operations for up to 1.5 seconds, and
  restarts the backing service if a request is still stuck.
- After `PrepareForSleep(false)` it probes the remote again and returns to
  normal operation.
- The public mount is never unmounted during suspend, and new requests are
  served locally while the system freezes.

## Limitations

- Offline writes are not supported.
- Partially cached files can only be read for cached ranges offline.
- Pinning or syncing large directories downloads every file through rclone
  and may take a long time on slow remotes.
- If an application has an in-flight operation during suspend, the proxy may
  abort it after the grace period; the operation has to be retried after
  resume.
- xattrs, ACLs and remote permission bits are not exposed, matching a plain
  rclone mount.
- The control socket is a user-only Unix socket; anyone who can connect to it
  can change the proxy mode or pin/unpin files as that user.

## Documentation

- [docs/architecture.md](docs/architecture.md) — modes, cache layout, pinning,
  suspend and recovery internals.
- [docs/configuration.md](docs/configuration.md) — daemon flags and runtime
  discovery details.
- [docs/systemd-user.md](docs/systemd-user.md) — user service setup.
- [docs/upstream-rclone-notes.md](docs/upstream-rclone-notes.md) — notes on
  upstream rclone issues and ideas that could replace or improve parts of
  this proxy.
- [docs/gentoo.md](docs/gentoo.md) — local Gentoo ebuild notes.

## License

MIT. See [LICENSE](LICENSE).
