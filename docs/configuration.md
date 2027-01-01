# Configuration reference

`rclone-proxy` has no configuration file of its own. The daemon is
configured entirely through command-line flags, and each running instance is
discovered by the CLI through a runtime descriptor.

## `rclone-proxy daemon` flags

Required:

| Flag | Description |
|---|---|
| `--mount PATH` | Public FUSE mount point served by the proxy. |
| `--backing PATH` | Hidden mount point of the backing rclone process. |
| `--cache-vfs PATH` | rclone VFS data cache directory for this remote/path. |
| `--cache-meta PATH` | rclone VFS metadata directory for this remote/path. |
| `--pin-dir PATH` | Directory for pinned files and directories. |

Optional:

| Flag | Default | Description |
|---|---|---|
| `--instance NAME` | base name of `--mount` | Instance label used in logs, status, default socket and discovery. Allowed characters: letters, digits, `-`, `_`, `.`. `--share` is a deprecated alias. |
| `--socket PATH` | `$XDG_RUNTIME_DIR/rclone-proxy/<instance>.sock` | Control Unix socket. |
| `--visited` | false | Enable the optional persisted visited-directory skeleton. When disabled, no bbolt database is opened or created; offline directories are synthesized from cached and pinned paths. |
| `--state-file PATH` | `<socket>.state.db` | bbolt database for the optional visited-directory index (used only with `--visited`). A legacy JSON file at this path is discarded; a corrupt database is quarantined and recreated. |
| `--stats-file PATH` | `<state-file base>.stats.json` | Small JSON file caching the last known remote quota for `df`. Independent of `--visited`. |
| `--probe HOST:PORT` | empty | TCP endpoint probed for remote availability. If empty, the probe is treated as always successful and only the backing mount is checked. |
| `--probe-interval DURATION` | `2s` | Interval between probes. |
| `--probe-timeout DURATION` | `3s` | Timeout of one probe. |
| `--probe-failures N` | `3` | Consecutive failed probes required to switch to offline. |
| `--wake-timeout DURATION` | `120s` | Maximum retry window for remote operations while a remote or disk wakes up. |
| `--wake-retry-interval DURATION` | `500ms` | Initial retry interval; grows with backoff. |
| `--fast-eio-grace DURATION` | `10s` | How long fast `EIO` must persist before the backing service is considered wedged. |
| `--recover-timeout DURATION` | `120s` | How long to wait for the backing mount after restarting the backing service. |
| `--remote REMOTE:PATH` | empty | Remote used for `rclone about` filesystem statistics. |
| `--rclone-config PATH` | empty | Path to `rclone.conf` passed to helper rclone commands. |
| `--backing-service UNIT` | empty | systemd user service restarted when sustained fast `EIO` indicates a wedged backing session (not restarted while writable handles are open). |
| `--uid UID` | current uid | Owner uid presented on files. |
| `--gid GID` | current gid | Owner gid presented on files. |
| `--allow-other` | false | Mount with `allow_other` and `default_permissions`. Requires `user_allow_other` in `/etc/fuse.conf`. |
| `--no-dbus` | false | Disable logind sleep inhibitor and suspend integration (for tests or systems without logind). |
| `--stats-interval DURATION` | `5m` | Refresh interval for remote `about` statistics. |
| `--stats-timeout DURATION` | `10s` | Timeout for one `rclone about` request. |
| `--scan-interval DURATION` | `15s` | Interval for rescanning the VFS cache and pinned store. |

All path flags are made absolute at startup. Instance names must be unique
among running instances because they determine the descriptor file name and
the default socket path.

## Relationship to the backing rclone

The proxy does not start rclone and does not parse `rclone.conf`. The backing
rclone is a separate service or process. The only contract between them is:

1. rclone mounts the remote at `--backing`.
2. rclone is started with `--cache-dir <VFS_CACHE_ROOT>`.
3. The proxy's `--cache-vfs` equals
   `<VFS_CACHE_ROOT>/vfs/<remote-name>/<remote-path>`.
4. The proxy's `--cache-meta` equals
   `<VFS_CACHE_ROOT>/vfsMeta/<remote-name>/<remote-path>`.

Example for remote `myremote:private` and cache root `/var/cache/rclone/user`:

```text
rclone --cache-dir /var/cache/rclone/user
  VFS data:     /var/cache/rclone/user/vfs/myremote/private
  VFS metadata: /var/cache/rclone/user/vfsMeta/myremote/private
```

If the layout differs (for example, rclone changed its cache layout or a
custom wrapper places data elsewhere), pass the real paths explicitly.

`--pin-dir`, `--state-file` and `--stats-file` are independent of rclone and
should be on persistent storage. Pin files are hard links to VFS cache files when both
directories are on the same filesystem; keep `--pin-dir` on the same
filesystem as `--cache-vfs` when possible to avoid copying data.

## Runtime discovery

The daemon creates `$XDG_RUNTIME_DIR/rclone-proxy/` with mode `0700` and, once
its control socket is listening, writes

```text
$XDG_RUNTIME_DIR/rclone-proxy/<instance>.json
```

containing `instance`, `mount`, `socket` and `pid`. The file is written
atomically and removed on clean shutdown only if it still belongs to the
current process. It is runtime state, not persistent configuration.

For CLI commands:

- An absolute path below a mount point selects the instance with the longest
  matching mount prefix. The path sent over the control socket is made
  relative to that mount.
- `rclone-pin list`, `status` and `usage` without a path query every live
  instance.
- `--socket` or `RCLONE_PROXY_SOCKET` bypasses discovery. In that mode, pass
  a path relative to the instance's mount point, or an absolute path when a
  descriptor for that socket exists.
- Descriptors whose socket does not exist or is not a Unix socket are
  ignored.

`rclone-proxy ctl --socket PATH <command> [path]` is the low-level form used
by scripts; it requires an explicit socket and accepts a relative path.
