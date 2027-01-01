#!/bin/sh
# Install `tl` into ~/.local from a GitHub release:
#   curl -LsSf https://raw.githubusercontent.com/opentalk-org/tensorlane/main/scripts/install.sh | sh
# TL_VERSION=0.1.0 selects a release, otherwise it is the latest.
set -eu
# Ranges such as A-Z have only ASCII letters.
export LC_ALL=C

say() { printf '%s\n' "$*"; }
fail() { say "install: $*" >&2; exit 1; }
need() { command -v "$1" > /dev/null 2>&1 || fail "$1 is required"; }
fetch() { curl --globoff --proto '=https' --tlsv1.2 -fLsS --retry 3 -o "$2" "$1" || fail "could not download $1"; }

target() {
    case "$(uname -m)" in
        x86_64 | amd64) arch=x86_64 ;;
        aarch64 | arm64) arch=aarch64 ;;
        *) fail "there is no release for $(uname -m)" ;;
    esac
    case "$(uname -s)-$arch" in
        Linux-*) say "$arch-unknown-linux-gnu" ;;
        Darwin-aarch64) say "$arch-apple-darwin" ;;
        *) fail "there is no release for $(uname -s) on $arch" ;;
    esac
}

# The name of a release, which becomes a part of an address.
version() {
    case "${1#v}" in
        '' | [!0-9]* | *[!0-9A-Za-z._-]* | *..*) fail "TL_VERSION is not a release: $1" ;;
    esac
    say "v${1#v}"
}

present() { [ -e "$1" ] || [ -L "$1" ]; }

# Remove the download. If the library was replaced without the `tl` that belongs to it, go back to the one before.
cleanup() {
    if [ -n "$replacing" ]; then
        rm -rf "$library"
        if present "$library.old"; then mv "$library.old" "$library"; fi
    fi
    rm -rf "$work"
}

checksum() {
    if command -v sha256sum > /dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d ' ' -f 1
}

# In a function, so that a download of this script that was cut short runs nothing.
main() {
    need curl
    need tar
    command -v sha256sum > /dev/null 2>&1 || need shasum
    name="tensorlane-$(target)"
    releases=https://github.com/opentalk-org/tensorlane/releases
    from="$releases/latest/download"
    if [ -n "${TL_VERSION:-}" ]; then
        tag="$(version "$TL_VERSION")"
        from="$releases/download/$tag"
    fi

    prefix="$HOME/.local"
    library="$prefix/lib/tensorlane"
    replacing=
    mkdir -p "$prefix/bin" "$prefix/lib"
    [ ! -d "$prefix/bin/tl" ] || fail "$prefix/bin/tl is a directory"
    # On the same file system as its destination, so that a rename puts each part in place.
    work="$(mktemp -d "$prefix/.tensorlane.XXXXXX")"
    trap cleanup EXIT
    trap 'exit 1' HUP INT TERM

    say "Downloading $name"
    fetch "$from/$name.tar.gz" "$work/$name.tar.gz"
    fetch "$from/SHA256SUMS.txt" "$work/SHA256SUMS.txt"
    expected="$(awk -v file="$name.tar.gz" '$2 == file { print $1 }' "$work/SHA256SUMS.txt")"
    [ -n "$expected" ] || fail "SHA256SUMS.txt does not list $name.tar.gz"
    [ "$(checksum "$work/$name.tar.gz")" = "$expected" ] || fail "$name.tar.gz does not match its checksum"
    tar -xzf "$work/$name.tar.gz" -C "$work"
    "$work/$name/bin/tl" --help > /dev/null || fail "this tl does not run on this machine"

    # Both or neither. Only renames happen while an interrupt has to wait. Without a library, a backup is what an
    # installation that was killed left behind, and remains the one to go back to.
    trap '' HUP INT TERM
    if present "$library"; then
        rm -rf "$library.old"
        mv "$library" "$library.old"
    fi
    replacing=yes
    mv "$work/$name/lib/tensorlane" "$library"
    mv -f "$work/$name/bin/tl" "$prefix/bin/tl"
    replacing=
    trap 'exit 1' HUP INT TERM
    rm -rf "$library.old"
    say "Installed $prefix/bin/tl"

    case ":$PATH:" in
        *":$prefix/bin:"*) ;;
        *)
            say "It is not on your PATH yet. Add this line to the profile of your shell:"
            say "  export PATH=\"\$HOME/.local/bin:\$PATH\""
            ;;
    esac
}

main
