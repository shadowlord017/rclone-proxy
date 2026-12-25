# Upstream rclone integration notes

Snapshot as of 2026-12-23. rclone is written in Go, uses
`github.com/hanwen/go-fuse/v2` and the SMB library
`github.com/cloudsoda/go-smb2`, so much of the design of `rclone-proxy` is
portable to rclone itself. This document records related upstream issues,
pull requests and ideas; it is not a commitment to change rclone.

## Mapping proxy features to rclone internals

| Proxy feature | Possible rclone location | Complexity / status |
|---|---|---|
| Pin files/directories and protect them from VFS eviction | `vfs/vfscache/cache.go` (`removeNotInUse`, `purgeClean`, `purgeOld`), `vfs/file.go`, `vfs/dir.go`, `vfs/rc.go` | Medium; a forum prototype exists |
| Warm/cold controls (download/evict on demand) | VFS pin logic plus RC API | Medium; prototype exists |
| Offline mode and serving cached content when the remote is unavailable | Persistent directory cache in `vfs/vfscommon` / `vfs` with cache fallback; directory cache is currently RAM-only | High; issues #7790 and #9343 |
| Reading partially cached files offline | `vfs/vfscache` already stores `Rs` ranges in `vfsMeta`; needs a layer that serves the VFS file without the remote | Medium/high, tied to offline mode |
| Recovery from a stale SMB session (fast EIO, restart backing) | `backend/smb/connpool.go` / `backend/smb/smb.go` (reconnect, liveness checks) | Upstream bugs #10499 and #10706 |
| Waiting for a sleeping HDD/NAS | `--timeout 60s` already works with a plain mount; a separate option would be configuration, not a patch | Low |
| Safe suspend (logind inhibitor, offline before freeze, abort in-flight FUSE) | `cmd/mountlib`, `vfs`, optional Linux-only mount mechanism | Issue #10519; an opt-in flag and logind delay inhibitor are discussed |
| `df` for remote quota and usage reporting | `rclone mount` already reports remote quota through statfs; `rclone about --json` is available externally | Low; CLI/GUI can use the RC API |
| GUI for pinning | `rclone gui` (built in since v1.74), `rclone/rclone-web`; new RC endpoints and a Pinned page | Medium, after RC endpoints exist |

## Relevant upstream issues and pull requests

### SMB stale connections

- **[#10499](https://github.com/rclone/rclone/issues/10499)** — `smb: failed
  connections are returned to the pool unchecked` (open, 2026-11-30). In
  `getConnection`, `pool[0]` is taken without a liveness check;
  `putConnection` in `defer` receives `err == nil`; a connection whose
  `--timeout` expired returns to the pool and later produces `i/o timeout`.
- **[#10706](https://github.com/rclone/rclone/issues/10706)** — `smb, ftp:
  listing fails with EOF after the server closed the idle connection`
  (open, 2026-12-22). Samba closes idle connections; the next listing fails
  with `EOF` or another error, and the following one succeeds. A fresh
  rclone process works.
- **#6735** (closed, 2023) — a related `--smb-idle-timeout` problem in
  `connpool.go`.

The proxy's restart-after-repeated-fast-EIO behavior is a workaround. The
proper fix is in the upstream SMB connection pool; after that the recovery
feature can be disabled or removed.

### Suspend

- **[#10519](https://github.com/rclone/rclone/issues/10519)** — `mount:
  in-flight FUSE requests block system suspend on Linux (tasks refusing to
  freeze in request_wait_answer), suspend loops forever` (open, 2026-12-02).
  Comments explain that `systemd-sleep` freezes `user.slice` before writing
  to `/sys/power/state`, that the rclone daemon is frozen too, and that lazy
  unmount does not release an already waiting FUSE call. An opt-in mount
  flag and a logind delay inhibitor are proposed; a documentation PR
  (#10568) is mentioned.

The proxy's approach (logind delay inhibitor, forced offline, wait up to
1.5 seconds, restart backing with `--no-block` if needed, release the
inhibitor) is a practical reference for this issue. An upstream version
should be opt-in and Linux/systemd-only, not change default behavior.

### Persistent directory cache and offline mode

- **[#7790](https://github.com/rclone/rclone/issues/7790)** — `Backup dir
  cache from ram to disk and reload into ram on reboot` (open, enhancement,
  help wanted, since 2024-04).
- **[#9343](https://github.com/rclone/rclone/issues/9343)** — `Allow mount
  to start without connection` (open, 2026-04-15).
- **[#4476](https://github.com/rclone/rclone/issues/4476)** — `VFS: Never
  expiring dir cache` (open, old request).

Maintainers previously noted that offline VFS behavior is not currently
possible and that a persistent directory cache does not exist. The proxy's
visited-directory state is a prototype, not a design for rclone.

### Pinning and cache policy

- **[Forum: VFS cache pin / warm / cold controls per file (prototype patch)](https://forum.rclone.org/t/vfs-cache-pin-warm-cold-controls-per-file-prototype-patch/54313)**
  (saipr0, 2026-10-05). The patch keeps a JSON pin file near `vfsMeta`,
  provides inherited directory pins and per-file exceptions, makes eviction
  skip pinned entries, and adds `vfs/pin`, `vfs/evict`, `vfs/retry` and
  `vfs/status` RC commands. Changes to existing files are about 65 lines;
  new code and tests are about 560 and 440 lines. No upstream PR yet.
- **[#8779](https://github.com/rclone/rclone/issues/8779)** — `Expose
  Per-File VFS Cache Status via RC API for File Manager Integration` (open,
  2025-08-27).
- **[PR #8784](https://github.com/rclone/rclone/pull/8784)** — `vfs/file-status`,
  `vfs/dir-status` (open). API names should be coordinated with the pin
  prototype's `vfs/status`.
- **[PR #10713](https://github.com/rclone/rclone/pull/10713)** — `vfs: add
  --vfs-cache-max-file-size` (open, 2026-12-23), another cache policy request
  that may overlap with pin/eviction work.

### Union backend

- **[#6164](https://github.com/rclone/rclone/issues/6164)** — `union rclone
  mount stop working if one upstream is down` (open). Union mounts can fail
  or lose files when an upstream is down, so offline/pin behavior cannot rely
  on union alone.

## Possible upstream strategy

Instead of porting the whole proxy, split it into independent upstream
changes and keep the proxy working in the meantime:

1. **SMB connection recovery** — help verify #10499 and #10706 with tests
   (Samba closing idle connections, retry through the mount). After an
   upstream fix the restart workaround becomes unnecessary.
2. **Pin/warm/cold** — start from the saipr0 prototype, align `vfs/status`
   with #8779/#8784, and expose RC endpoints so a GUI can use them.
3. **Persistent directory cache / offline fallback** — write an RFC or issue
   in the spirit of #7790 and #9343. Decide what to persist (directory
   entries, attributes, cached `vfsMeta` ranges), where to store it, and how
   to invalidate it when the remote returns.
4. **Suspend** — participate in #10519 with an opt-in logind delay inhibitor,
   offline transition and proper cancellation of in-flight requests. Keep it
   in the proxy until accepted.
5. **GUI** — once pin/status RC endpoints exist, add a page to
   `rclone/rclone-web`; the frontend can be developed against `rclone gui`
   without rebuilding rclone.

### Local fork fallback

- Base on `github.com/rclone/rclone` tag `v1.76.x` or current master.
- Keep new files isolated (`vfs/pin*.go`, `vfs/vfscache/pin*.go`,
  `vfs/rc_pin*.go`) with small hooks in existing files so rebases are cheap.
- Run `go test ./vfs/... ./backend/smb/...`; SMB bugs need a test with a
  Samba server closing idle connections; suspend needs manual or integration
  testing with logind.
- rclone is MIT licensed, so a compatible license is required for upstream
  contributions. This project uses MIT.

## Useful links

- rclone mount/VFS docs: <https://rclone.org/commands/rclone_mount/>
- rclone RC API: <https://rclone.org/rc/>
- rclone Web UI: <https://github.com/rclone/rclone-web>
- rclone source: <https://github.com/rclone/rclone>
- Forum discussions on offline VFS:
  <https://forum.rclone.org/t/enable-to-mount-remotes-offline-in-case-a-vfs-cache-exists/29821>
  and
  <https://forum.rclone.org/t/cache-remote-offline-cache/45127>
- Pin prototype patch:
  <https://github.com/saipr0/workspace-storage/blob/main/rclone/workspace.patch>
