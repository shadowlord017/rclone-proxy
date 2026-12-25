# Gentoo packaging notes

The ebuild is kept outside the upstream repository, in a local overlay or a
separate overlay repository. It only builds and installs the binaries:

- `/usr/bin/rclone-proxy`
- `/usr/bin/rclone-pin` (symlink to `rclone-proxy`)
- documentation

It intentionally installs no systemd units: neither system units nor user
units under `/usr/lib/systemd/user`. The example user units remain in
`examples/systemd/user/` and are copied and edited by each user.

## Ebuild outline

- `EAPI=8`, `inherit go-module`
- Source: archive of tag `v${PV}` plus a vendor tarball created with
  `go mod vendor` and attached to the release (or placed in `DISTDIR` for a
  local overlay).
- Build dependency: `>=dev-lang/go-1.26.0`
- Runtime dependencies: `net-misc/rclone`, `sys-fs/fuse`,
  `sys-apps/systemd`
- License: `MIT` for the project plus `BSD` for the statically linked Go
  dependencies
- Compile with `-ldflags "-s -w -X main.version=${PV}"`
- `src_test`: `ego test ./...` (unit tests only; FUSE integration tests are
  not part of `go test ./...`)
- `src_install`: `dobin rclone-proxy`, `dosym rclone-proxy /usr/bin/rclone-pin`,
  docs.

## Vendor tarball

```bash
go mod vendor
tar --create --owner root --group root --auto-compress \
    --file rclone-proxy-${PV}-vendor.tar.xz rclone-proxy-${PV}/vendor
```

Place the tarball in `DISTDIR` for a local overlay, or publish it as a
release asset so `SRC_URI` can fetch it.

## Local overlay installation

Copy the package directory into the overlay under `net-misc/rclone-proxy/`,
including the ebuild, `metadata.xml` and a generated `Manifest`. Generate
the manifest with `ebuild ... manifest` or `pkgdev manifest`, then install
with `emerge net-misc/rclone-proxy`. Writing to a root-owned overlay
directory needs appropriate privileges.
