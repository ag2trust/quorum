#!/usr/bin/env bash
# Run every hostile-git suite against the git floor (2.43.x).
#
#   scripts/ci-hostile-git-floor.sh install <prefix>   build pinned git into <prefix>
#   scripts/ci-hostile-git-floor.sh run                run quorum/tests/hostile_git_*.rs
#
# `install` downloads a pinned git source tarball, verifies its sha256 before
# extracting, and builds it into <prefix>. `run` asserts that the git first on
# PATH is 2.43.x and runs each suite discovered by the file-name convention,
# so suites added later are picked up without editing the workflow. An empty
# glob or a wrong git version fails.
set -euo pipefail

GIT_FLOOR_VERSION=2.43.7
# "<sha256> <url>" per source, tried in order. Each pin authenticates its own
# tarball, so the host is not trusted. GitHub's tag archive comes first because
# CI runs on GitHub; the kernel.org release tarballs are fallbacks.
GIT_FLOOR_SOURCES=(
    "e3515ee128ce124d69f925d8062d165c3599b172593a9e0cf4a830f682a94b9b https://github.com/git/git/archive/refs/tags/v${GIT_FLOOR_VERSION}.tar.gz"
    "657e2374455d9e62f6cdb3e7c55d867b6db5404d744e97e112cc5b0db687a19f https://mirrors.edge.kernel.org/pub/software/scm/git/git-${GIT_FLOOR_VERSION}.tar.xz"
    "657e2374455d9e62f6cdb3e7c55d867b6db5404d744e97e112cc5b0db687a19f https://cdn.kernel.org/pub/software/scm/git/git-${GIT_FLOOR_VERSION}.tar.xz"
)
SUITE_GLOB='quorum/tests/hostile_git_*.rs'

die() { echo "ci-hostile-git-floor: $*" >&2; exit 1; }

# Render ESC and other C0 controls (except tab/newline) visibly, so hostile test
# data or a coloured tool cannot put terminal escapes into the job log; log
# readers that reject escape sequences would otherwise hide the failure.
plain() { LC_ALL=C sed -e 's/\x1b/<ESC>/g' -e 's/[\x01-\x08\x0b-\x1a\x1c-\x1f\x7f]/<CTL>/g'; }

install_floor() {
    local prefix=${1:?usage: install <prefix>}
    local work
    work=$(mktemp -d)
    trap 'rm -rf "$work"' RETURN
    local source sha url fetched=
    for source in "${GIT_FLOOR_SOURCES[@]}"; do
        sha=${source%% *}
        url=${source#* }
        echo "ci-hostile-git-floor: downloading $url"
        # Connection resets (curl exit 56) are retried only with --retry-all-errors.
        if curl --fail --silent --show-error --location \
            --retry 5 --retry-all-errors --retry-delay 2 \
            --output "$work/git.tar" "$url"; then
            # A served tarball that does not match its pin is never built.
            echo "${sha}  $work/git.tar" | sha256sum --check --strict - ||
                die "sha256 mismatch for $url"
            fetched=1
            break
        fi
        echo "ci-hostile-git-floor: download failed from $url" >&2
    done
    [ -n "$fetched" ] || die "could not download git ${GIT_FLOOR_VERSION}"
    mkdir "$work/src"
    tar -xf "$work/git.tar" -C "$work/src" --strip-components=1
    # C17: GCC 15 defaults to C23, whose <stddef.h> defines an `unreachable()`
    # macro that breaks git 2.43's reflog.c (`static int unreachable(...)`).
    make -C "$work/src" -j"$(nproc)" prefix="$prefix" CFLAGS="-O2 -std=gnu17" \
        NO_GETTEXT=1 NO_TCLTK=1 NO_PERL=1 NO_PYTHON=1 all install 2>&1 >/dev/null | plain
    "$prefix/bin/git" --version
}

assert_floor_version() {
    local version
    version=$(git --version)
    echo "$version"
    case "$version" in
        "git version 2.43."*) ;;
        *) die "expected git 2.43.x first on PATH, got: $version" ;;
    esac
}

run_suites() {
    assert_floor_version
    shopt -s nullglob
    local suites=($SUITE_GLOB)
    shopt -u nullglob
    [ ${#suites[@]} -gt 0 ] || die "no suites match $SUITE_GLOB"
    local suite name
    for suite in "${suites[@]}"; do
        name=$(basename "$suite" .rs)
        echo "::group::$name"
        cargo test --color never --package quorum --test "$name" -- --color never 2>&1 | plain
        echo "::endgroup::"
    done
}

case "${1:-}" in
    install) shift; install_floor "$@" ;;
    run) run_suites ;;
    *) echo "usage: $0 install <prefix> | run" >&2; exit 2 ;;
esac
