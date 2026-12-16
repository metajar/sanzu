#!/bin/sh
# Writes /licenses/README.txt of a published image, in two steps of its build.
# Facts only: what is in the image, where it comes from, where its source is.
#
#   readme.sh head INDEX.tsv PATCHDIR   in the build stage (env: NAME, UPSTREAM, RELEASE, SOURCE)
#   readme.sh base BASE_IMAGE           in the final stage, on the base image itself
set -eu
fail() { echo "readme.sh: FAIL: $*" >&2; exit 1; }
repo=https://github.com/metajar/sanzu

case "${1:-}" in
head)
  index=$2 patches=$3
  : "${NAME:?}" "${UPSTREAM:?}" "${RELEASE:?}" "${SOURCE:?}"
  cat <<EOF
$NAME: licences and sources
==========================

$UPSTREAM

EOF
  changed=""
  if ls "$patches"/*.patch >/dev/null 2>&1; then
    changed=$(sed -n 's|^+++ b/||p;s|^--- a/||p' "$patches"/*.patch | sort -u)
    [ -n "$changed" ] || fail "no changed file found in $patches/*.patch"
    printf 'MODIFIED by the Sanzu project (%s). Changed files of the upstream source:\n\n' "$repo"
    echo "$changed" | sed 's/^/  /'
    # A directory beside the patches holds files of ours that stand in for upstream ones (apply.sh).
    for d in "$patches"/*/; do
      [ -d "$d" ] || continue
      printf '\nReplaced, not changed: the upstream files of internal/%s are removed, and a file\nwritten by the Sanzu project is in their place.\n' "$(basename "$d")"
    done
  else
    printf 'No file of the upstream source is changed.\n'
  fi
  cat <<EOF

Source of what was built here: $repo, tag $RELEASE, $SOURCE

Go modules and Go
-----------------
INDEX.tsv lists every Go module linked into the program, and Go itself: version,
licences, the licence files in this directory, and where the source is.

EOF
  mpl=$(awk -F'\t' 'NR > 1 && $3 ~ /MPL-2\.0/ { print "  " $1 " " $2 "\n    " $5 }' "$index")
  if [ -n "$mpl" ]; then
    printf 'Modules under MPL-2.0, used without changes, and their source:\n\n%s\n' "$mpl"
  fi
  ;;
base)
  cat <<EOF

Base image
----------
$2

Packages it brings, their licences and their source:

EOF
  if [ -f /lib/apk/db/installed ]; then
    # P name, V version, L licence, o source package, c commit of Alpine's package tree.
    awk -F: '
      $1 == "P" { p = $2 } $1 == "V" { v = $2 } $1 == "L" { l = $2 }
      $1 == "o" { o = $2 } $1 == "c" { c = $2 }
      /^$/ && p != "" {
        print "  " p " " v ": " l
        print "    https://git.alpinelinux.org/aports/tree/main/" o "?id=" c
        p = ""
      }' /lib/apk/db/installed
    # Notices (MIT, BSD) that go with a binary copy; licences/base/goflow2/ holds them for exactly these versions.
    for p in musl musl-utils busybox apk-tools; do
      v=$(awk -F: -v want="$p" '$1 == "P" { p = $2 } $1 == "V" && p == want { print $2 }' /lib/apk/db/installed)
      for f in "/licenses/base/$p-$v".*; do
        [ -f "$f" ] || fail "no $f: the base image has another $p, add its notices to enrichers/licences/base/goflow2"
      done
    done
    printf '\nThe address of a package is its build recipe in Alpine, which names the upstream source\narchive; Alpine keeps these archives at https://distfiles.alpinelinux.org/distfiles/.\n'
  else
    bb=$(busybox 2>&1 | sed -n '1s/^BusyBox v\([0-9][0-9.]*\).*/\1/p')
    [ -n "$bb" ] || fail "no busybox version"
    libc=$(/lib/libc.so.6 | sed -n '1p')
    deb=$(echo "$libc" | sed -n 's/.*(Debian GLIBC \([^)]*\)).*/\1/p')
    [ -n "$deb" ] || fail "no Debian version of glibc in: $libc"
    for f in "busybox-$bb.txt" "glibc-$deb.copyright"; do
      [ -f "/licenses/base/$f" ] || fail "no /licenses/base/$f: the base image has another version, add its notices to enrichers/licences/base/connect"
    done
    cat <<EOF
  busybox $bb: GPL-2.0-only
    https://busybox.net/downloads/busybox-$bb.tar.bz2
    build configuration: https://github.com/docker-library/busybox
  glibc $deb (Debian's build): LGPL-2.1-or-later, parts under other licences, all in base/glibc-$deb.copyright
    https://snapshot.debian.org/package/glibc/$deb/
EOF
  fi
  # The texts of the GPL programs, from the build image (copied there by the Dockerfile).
  [ -d /licenses/base ] || fail "no /licenses/base"
  printf '\nLicence texts in base/: %s\n' "$(echo $(ls /licenses/base))"
  ;;
*) fail "usage: readme.sh head|base" ;;
esac
