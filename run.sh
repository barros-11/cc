#!/bin/bash
# Entry point used by the test bench:
#   ./run.sh broker|publisher|subscriber --id <id> --config <absolute path>
# Compiles src/ (only when needed, and only once even if three roles start at
# the same time), then replaces itself with the compiled binary.
set -euo pipefail

# Resolve our own directory; never assume the caller's working directory.
here=$(cd "$(dirname "$0")" && pwd)

# Never let `go` download a toolchain: the grading machine has no network.
export GOTOOLCHAIN=local

# The build cache defaults to ~/.cache/go-build; fall back to /tmp if HOME is
# unset or its cache dir is not writable.
if [ -z "${GOCACHE:-}" ]; then
	cache="${XDG_CACHE_HOME:-${HOME:-/nonexistent}/.cache}/go-build"
	if ! mkdir -p "$cache" 2>/dev/null || [ ! -w "$cache" ]; then
		export GOCACHE="/tmp/cc-gocache-$(id -u)"
	fi
fi

# Put the binary next to us if we can write there, else in a per-checkout
# directory under /tmp (keyed by a checksum of $here so copies don't collide).
bindir="$here/bin"
if ! mkdir -p "$bindir" 2>/dev/null || [ ! -w "$bindir" ]; then
	bindir="/tmp/cc-$(id -u)-$(printf %s "$here" | cksum | cut -d' ' -f1)/bin"
	mkdir -p "$bindir"
fi
bin="$bindir/cc"

# Stale if the binary is missing or anything under src/ (files or directories,
# so deletions count too) is newer than it.
needs_build() {
	[ ! -x "$bin" ] || [ -n "$(find "$here/src" -newer "$bin" -print -quit)" ]
}

if needs_build; then
	# The three roles may start at the same instant. flock serialises them: the
	# first one builds, the others wait for the lock and then re-check, see a
	# fresh binary and skip. The lock is held by fd 9 of this subshell only, so
	# it is released before `exec` below; otherwise the long-running process
	# would inherit it and block every later run.sh.
	(
		flock 9
		if needs_build; then
			echo "run.sh: building $bin" >&2
			# Build to a temp file in the same directory, then rename: mv within
			# one filesystem is atomic, so nobody ever execs a half-written binary.
			tmp=$(mktemp "$bindir/.cc.XXXXXX")
			trap 'rm -f "$tmp"' EXIT
			(cd "$here/src" && go build -o "$tmp" .)
			mv -f "$tmp" "$bin"
		fi
	) 9>"$bindir/.build.lock"
fi

# exec replaces this shell with the binary (same PID, same process group), so
# the test bench's SIGTERM/SIGSTOP/SIGCONT reach the real process directly.
exec "$bin" "$@"
