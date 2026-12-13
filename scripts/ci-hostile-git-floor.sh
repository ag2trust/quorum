#!/usr/bin/env bash
# Run every hostile-git suite against the git floor (2.43.x).
#
#   scripts/ci-hostile-git-floor.sh install <prefix>   build pinned git into <prefix>
#   scripts/ci-hostile-git-floor.sh run                run quorum/tests/hostile_git_*.rs
#
# `install` downloads a pinned kernel.org tarball, verifies its sha256 before
# extracting, and builds it into <prefix>. `run` asserts that the git first on
# PATH is 2.43.x and runs each suite discovered by the file-name convention,
# so suites added later are picked up without editing the workflow. An empty
# glob or a wrong git version fails.
set -euo pipefail

GIT_FLOOR_VERSION=2.43.7
GIT_FLOOR_SHA256=657e2374455d9e62f6cdb3e7c55d867b6db5404d744e97e112cc5b0db687a19f
# The sha256 pin, not the host, authenticates the tarball, so any mirror works.
GIT_FLOOR_URLS=(
    "https://mirrors.edge.kernel.org/pub/software/scm/git/git-${GIT_FLOOR_VERSION}.tar.xz"
    "https://cdn.kernel.org/pub/software/scm/git/git-${GIT_FLOOR_VERSION}.tar.xz"
)
SUITE_GLOB='quorum/tests/hostile_git_*.rs'

die() { echo "ci-hostile-git-floor: $*" >&2; exit 1; }

install_floor() {
    local prefix=${1:?usage: install <prefix>}
    local work
    work=$(mktemp -d)
    trap 'rm -rf "$work"' RETURN
    local url fetched=
    for url in "${GIT_FLOOR_URLS[@]}"; do
        # Connection resets (curl exit 56) are retried only with --retry-all-errors.
        if curl --fail --silent --show-error --location \
            --retry 5 --retry-all-errors --retry-delay 2 \
            --output "$work/git.tar.xz" "$url"; then
            fetched=1
            break
        fi
        echo "ci-hostile-git-floor: download failed from $url" >&2
    done
    [ -n "$fetched" ] || die "could not download git ${GIT_FLOOR_VERSION}"
    echo "${GIT_FLOOR_SHA256}  $work/git.tar.xz" | sha256sum --check --strict -
    mkdir "$work/src"
    tar -xJf "$work/git.tar.xz" -C "$work/src" --strip-components=1
    make -C "$work/src" -j"$(nproc)" prefix="$prefix" \
        NO_GETTEXT=1 NO_TCLTK=1 NO_PERL=1 NO_PYTHON=1 all install >/dev/null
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
        cargo test --package quorum --test "$name"
        echo "::endgroup::"
    done
}

case "${1:-}" in
    install) shift; install_floor "$@" ;;
    run) run_suites ;;
    *) echo "usage: $0 install <prefix> | run" >&2; exit 2 ;;
esac
