# Architecture and internals

## Components

`rclone-proxy` is a FUSE filesystem that forwards online requests to a
backing `rclone mount` and serves local cache content when the remote is not
available. It does not implement a remote backend itself; rclone handles
protocols, caching, uploads and configuration.

There are two independent Linux processes:

1. **Backing rclone** (`rclone-proxy-backing@<instance>.service`): mounts the
   remote at a hidden path and owns the VFS cache.
2. **Proxy** (`rclone-proxy@<instance>.service`): mounts the public path and
   presents a merged view of online remote state and local cache/pin state.

## State model

The proxy keeps:

- `cacheFiles`: files found by scanning the VFS cache metadata directory;
- `pinEntries`: files and directories under `--pin-dir`;
- `cacheChildren`/`pinChildren`: direct-child indexes for those in-memory
  maps;
- `derivedDirs`/`derivedChildren`: implicit parent directories synthesized
  from cached and pinned paths;
- an optional bbolt database with the visited-directory skeleton
  (`--visited`, disabled by default);
- a small separate JSON file with cached remote quota for `df`;
- online/offline state, probe status, active remote operation counters and
  cached `rclone about` statistics.

The cache scanner reads rclone's `vfsMeta` files to determine cached byte
ranges (`Rs`) and whether a file is complete. The pin scanner mirrors the pin
directory. Periodic scans refresh both. Offline `lookup` and `readdir` merge
these maps with the implicit parent directories, and with the optional
visited-directory database when enabled; the full merged tree is never
materialized or persisted as one object.

### Visited-directory store (optional)

With `--visited=false` (the default) no state database is opened or created.
Offline listings contain only cached and pinned entries plus the parent
directories required to reach them.

With `--visited=true`, visited directories are stored in `<state-file>`
(bbolt, single file). Keys in the `children` bucket are `parent\x00name`,
which gives an efficient prefix scan for direct children of any directory.
Values hold optional mode and mtime (12 bytes). Ancestors of a recorded path
are inserted automatically.

Updates from FUSE lookup/readdir are deduplicated through a compact hash set of
known paths and queued in a bounded in-memory buffer (32k entries / 8 MiB by
default). A dedicated writer goroutine commits batches to bbolt (up to 4,096
entries or once per second). If the queue fills, the producer asks for a flush
and waits for the in-memory batch to be taken (backpressure) instead of growing
without bound. On a write error the batch is dropped, the paths are removed
from the known set so a later scan can retry them, the error is logged
rate-limited, and online/cache/pin operation continues. Pending records are
flushed on offline transition, manual offline, `PrepareForSleep(true)` and
clean shutdown.

A legacy JSON state file at this path is discarded. A corrupt bbolt file is
renamed to `<state-file>.corrupt-<timestamp>` and recreated empty; offline
mode then falls back to the VFS cache and pinned files until online scans
repopulate the directory skeleton.

## Online mode

- `lookup`, `getattr`, `readdir` and mutations are sent to the backing mount.
- Remote operations are counted (`beginRemote`/`done`) so suspend and state
  transitions know whether any request is in flight.
- `retryOnline` retries operations that fail while the server is reachable
  but a disk or network is waking up, up to `--wake-timeout`. Definitive
  errors such as `ENOENT` are not retried. When the budget is exhausted the
  operation returns `EIO`; the proxy never replaces an error with an empty
  listing while it believes the server is online.
- If the backing mount is temporarily missing while the probe is not down and
  offline was not forced (for example during a backing service restart), the
  proxy treats this as a transient recovery state. Mutations, opens and
  lookups wait for the backing mount to return (bounded by `--wake-timeout`
  and `--recover-timeout`) instead of failing immediately with
  `EROFS`/`ENETDOWN`.
- The proxy probes the TCP address from `--probe` and checks whether the
  backing mount is present. Hard read-only offline mode is entered after
  `--probe-failures` consecutive failed probes, an explicit `offline`
  command, or `PrepareForSleep(true)`. A missing backing mount while the
  probe is healthy is handled as the transient recovery state above.
- **Fast EIO recovery:** if rclone fails quickly with `EIO` while the probe
  succeeds and the backing mount is present, the proxy retries for
  `--fast-eio-grace` before treating it as a wedged remote session (for
  example an SMB connection pool problem). Only sustained fast EIO restarts
  the service named by `--backing-service` (single-flight with a 10 second
  cooldown) and retries. The restart is skipped while writable file handles
  are open, because restarting the backing mount invalidates those handles.
  Rename, unlink and rmdir are retried without restarting the backing service
  at all: an SMB sharing violation while a file is still open/uploading is
  transient and is not fixed by a restart.

## Offline mode

- No requests are sent to the remote or backing mount.
- The visible tree contains:
  - everything present in rclone's VFS cache metadata;
  - pinned files and directories;
  - parent directories synthesized from cached/pinned paths;
  - with `--visited=true`, also directories observed while online.
- Files that are neither cached nor pinned are absent from listings and
  return `ENOENT` immediately.
- All mutations fail with `EROFS`.
- For partially cached files, only cached ranges are readable. The proxy
  opens such files with direct I/O so uncached holes are not silently
  zero-filled by the page cache. Reads outside cached ranges fail or stop at
  the cached boundary.
- `statfs` returns the last known remote total/used/free values from the
  small stats file; local cache and pin usage is available through
  `rclone-pin usage`.

## Pinning

- A pinned file normally becomes a hard link in `--pin-dir` to the fully
  cached file in the VFS data cache. The link is created atomically using a
  temporary name and `rename`.
- If a file is not complete in the cache, the proxy can download it through
  the backing mount and copy it into the pin store.
- Pinning a directory walks all files and pins each one; offline pinning
  accepts only files already complete in the cache. With `--visited=true` it
  also recreates the visited directory skeleton from the state database.
- rclone's cache eviction only touches its own `vfs/` and `vfsMeta/`
  directories, so pinned hard links keep the data alive.
- A periodic scan and `rclone-pin sync` refresh pin links when a cached file
  is updated online.
- `unlink`/`rmdir` through the proxy removes the corresponding pin copy.

## Suspend/resume

- At startup the proxy calls logind's
  `org.freedesktop.login1.Manager.Inhibit("sleep", ..., "delay")` and keeps
  the file descriptor open.
- On `PrepareForSleep(true)`:
  1. forced offline is enabled;
  2. cache metadata and pins are rescanned;
  3. active remote operations are awaited for up to 1.5 seconds;
  4. if a request is still blocked, the backing service is restarted with
     `systemctl --user restart --no-block` to break the in-flight FUSE call;
  5. the inhibitor is released so the kernel can freeze user processes.
- During freeze, new FUSE requests are served from memory and local files
  without contacting the backing rclone.
- On `PrepareForSleep(false)` the proxy probes again and resumes online mode.
- The public mount point is not unmounted during suspend.

## Control API

The daemon listens on a Unix socket with mode `0600`. Requests and responses
are JSON objects:

```json
{"cmd": "pin", "path": "Docs/file.pdf", "force": false}
```

Commands include `status`, `usage`, `offline`, `online`, `refresh`, `pin`,
`unpin`, `list`, `sync` and `ping`. `rclone-proxy ctl` and the `rclone-pin`
shortcuts are thin clients for this protocol.
