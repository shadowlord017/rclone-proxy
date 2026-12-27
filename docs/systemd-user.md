# Running with systemd user services

All services are user units under `~/.config/systemd/user/`. No system-wide
units, root privileges, autofs or `/etc/systemd/system` files are needed. The
repository ships examples only and does not install or enable any units.

## 1. Install the binaries

Install globally through the Gentoo ebuild (`/usr/bin/rclone-proxy`), or
manually:

```bash
sudo make install                  # /usr/local/bin
# or
make install PREFIX="$HOME/.local" # ~/.local/bin
```

If you install outside `/usr/bin`, adjust `ExecStart=` in the example units
to the actual binary path (for example `%h/.local/bin/rclone-proxy`).

## 2. Create an environment file per instance

Each instance has an arbitrary name, for example `private`, `work` or
`archive`. Copy the example:

```bash
mkdir -p ~/.config/rclone-proxy
cp examples/rclone-proxy.env.example ~/.config/rclone-proxy/private.env
$EDITOR ~/.config/rclone-proxy/private.env
```

Set:

- `REMOTE` — rclone remote and path, e.g. `myremote:private`;
- `RCLONE_CONFIG` — path to `rclone.conf`;
- `MOUNT` — public mount point, e.g. `/home/user/server/private`;
- `BACKING_MOUNT` — hidden mount point, e.g. `/run/user/1000/rclone-backing/private`;
- `VFS_CACHE_ROOT` — root passed to rclone's `--cache-dir`;
- `CACHE_VFS` — `<VFS_CACHE_ROOT>/vfs/<remote>/<path>`;
- `CACHE_META` — `<VFS_CACHE_ROOT>/vfsMeta/<remote>/<path>`;
- `PIN_DIR` — pinned files directory;
- `STATE_FILE` — optional bbolt visited-directory database path (`*.db`), used only if the unit also passes `--visited`; the small `df` quota cache defaults to `<state-file base>.stats.json` (override with `--stats-file`);
- `PROBE_ADDR` — `host:port` of the remote for availability probes.

The cache paths must match the backing rclone's cache layout. See
[configuration.md](configuration.md#relationship-to-the-backing-rclone).

## 3. Install the user units

```bash
mkdir -p ~/.config/systemd/user
cp examples/systemd/user/rclone-proxy-backing@.service.example \
   ~/.config/systemd/user/rclone-proxy-backing@.service
cp examples/systemd/user/rclone-proxy@.service.example \
   ~/.config/systemd/user/rclone-proxy@.service
systemctl --user daemon-reload
```

The units read `~/.config/rclone-proxy/%i.env`, where `%i` is the instance
name.

## 4. Start one or more instances

```bash
systemctl --user enable --now rclone-proxy-backing@private.service
systemctl --user enable --now rclone-proxy@private.service

# A second instance using different remote, mount and cache paths:
systemctl --user enable --now rclone-proxy-backing@archive.service
systemctl --user enable --now rclone-proxy@archive.service
```

Check status and logs:

```bash
systemctl --user --no-pager status 'rclone-proxy@*.service' 'rclone-proxy-backing@*.service'
journalctl --user -u 'rclone-proxy@private.service'
```

The proxy service starts even if the backing service failed to mount; it
serves cached/pinned content in offline mode and switches to online when the
backing mount appears.

## 5. Verify discovery

With instances running:

```bash
rclone-pin status                 # all live instances
rclone-pin usage                  # all live instances
rclone-pin status /home/user/server/private   # one instance by mount path
ls "$XDG_RUNTIME_DIR/rclone-proxy/"            # *.json descriptors and *.sock
```

## Notes

- The example units use `--probe ${PROBE_ADDR}`. Remove that line if you do
  not want an independent TCP probe.
- `--allow-other`, `--uid` and `--gid` are optional; add them to `ExecStart`
  if needed. `allow_other` also needs `user_allow_other` in `/etc/fuse.conf`.
- The recovery feature uses `systemctl --user restart --no-block` on the
  service named by `--backing-service`; adjust that argument if your backing
  unit has a different name.
- Suspend integration uses the D-Bus logind `sleep` delay inhibitor; it can
  be disabled with `--no-dbus`.
- The public mount point stays mounted during suspend and offline operation.
- Removing an instance: stop and disable both units, then delete its env
  file and, if no longer needed, its pin directory and state file.
