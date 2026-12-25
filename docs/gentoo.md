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

## Release assets and vendor tarball

The `.github/workflows/release.yml` workflow builds and publishes the two
release assets for a tag:

- `rclone-proxy-<version>.tar.gz` — source archive created from the tagged
  commit with `git archive` and a `rclone-proxy-<version>/` prefix;
- `rclone-proxy-<version>-vendor.tar.xz` — `vendor/` created with
  `go mod vendor` from the same tagged commit, packed with a
  `rclone-proxy-<version>/vendor/` prefix so `go-module.eclass` can unpack
  it over the source tree.

It runs on every `v*` tag push. For an existing tag without an automatic run,
use the workflow's `workflow_dispatch` input with that tag name.

If building manually:

```bash
git archive --format=tar.gz --prefix="rclone-proxy-${PV}/" \
    -o "rclone-proxy-${PV}.tar.gz" HEAD
go mod vendor
stage="$(mktemp -d)"
mkdir -p "$stage/rclone-proxy-${PV}"
mv vendor "$stage/rclone-proxy-${PV}/vendor"
tar --owner=0 --group=0 -C "$stage" -cJf \
    "rclone-proxy-${PV}-vendor.tar.xz" "rclone-proxy-${PV}/vendor"
```

The ebuild's `SRC_URI` points to both release assets, and `Manifest` must
contain the hashes of those exact files. For a local overlay the same files
can be placed in `DISTDIR` instead of downloading them.

## Local overlay installation

Copy the package directory into the overlay under `net-misc/rclone-proxy/`,
including the ebuild, `metadata.xml` and a generated `Manifest`. Generate
the manifest with `ebuild ... manifest` or `pkgdev manifest`, then install
with `emerge net-misc/rclone-proxy`. Writing to a root-owned overlay
directory needs appropriate privileges. No local copies of the tarballs are
needed: Portage downloads both release assets from `SRC_URI` and verifies
them against `Manifest`.

The ebuild uses `KEYWORDS="~amd64"` because the package is not stabilized.
On a stable `amd64` profile, accept the keyword for this package:

```bash
mkdir -p /etc/portage/package.accept_keywords
echo 'net-misc/rclone-proxy ~amd64' > /etc/portage/package.accept_keywords/rclone-proxy
```

If an older local `Manifest` was generated from a different source tarball,
regenerate it from the actual release assets (or let Portage refetch after
removing stale files from `DISTDIR`).
