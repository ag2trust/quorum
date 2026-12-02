#!/bin/sh
# serve-supervisor.sh — rebuild-verify-relaunch wrapper for quorum serve.
#
# Runs `quorum serve "$@"` in a loop. On the self-update handoff code 75:
#   1. take an exclusive self-update lock scoped to the repo's git dir
#      (flock(1) on .git/quorum-self-update.lock; when flock is unavailable,
#      a pid file .git/quorum-self-update.lock.pid created by the shell's own
#      noclobber O_CREAT|O_EXCL open — not by an external mkdir, whose
#      exclusivity varies by implementation), waiting at most
#      QUORUM_BUILD_TIMEOUT seconds. Several supervisors sharing one checkout
#      therefore fetch/merge/build one at a time.
#   2. git fetch origin $SELF_UPDATE_BRANCH (default: QUORUM_BASE_BRANCH, then main)
#   3. git merge --ff-only to advance the working tree (a no-op merge, e.g.
#      another supervisor already advanced it, still proceeds to the build)
#   4. ./dev-install.sh (build + verify), with a 300s timeout
#   5. release the lock; on success relaunch new binary
#   6. On failure (including lock timeout): alert loudly, relaunch OLD binary
#      (no retry until sha changes)
#
# Signals (INT/TERM) are forwarded to the child daemon and the supervisor
# waits for it to exit before exiting itself — no orphaned daemons.
#
# Contract: the daemon uses 75 only after a self-update drain (or when its
# schema is too new to read). Any other exit code is propagated and stops the
# supervisor; a crash is never mistaken for an upgrade signal.
# Thrash guard: max 6 restarts per hour.
#
# Usage:
#   scripts/serve-supervisor.sh [quorum serve flags...]
#
# Env overrides:
#   QUORUM_REPO_DIR          repo to fetch from (default: script's own repo root)
#   QUORUM_SERVE_BIN         binary to run (default: quorum, found via PATH)
#   QUORUM_SELF_UPDATE_BRANCH branch to fetch/rebuild and pass to daemon staleness checks
#                              (default: QUORUM_BASE_BRANCH, then main)
#   QUORUM_BASE_BRANCH       legacy fallback for QUORUM_SELF_UPDATE_BRANCH
#   --self-update-branch     caller-supplied daemon branch takes precedence over
#                            both environment controls and is forwarded unchanged
#   --self-update-source-dir caller-supplied daemon staleness source is forwarded
#                            unchanged; otherwise the supervisor appends
#                            `--self-update-source-dir "$REPO_DIR"` so the daemon
#                            polls the checkout this wrapper rebuilds. (The
#                            wrapper itself always fetches/rebuilds REPO_DIR.)
#   QUORUM_THRASH_MAX        max restarts per hour (default: 6)
#   QUORUM_THRASH_WINDOW     thrash window in seconds (default: 3600)
#   QUORUM_BUILD_TIMEOUT     timeout for dev-install.sh in seconds (default: 300)

set -u

REPO_DIR="${QUORUM_REPO_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
SERVE_BIN="${QUORUM_SERVE_BIN:-quorum}"
SELF_UPDATE_BRANCH="${QUORUM_SELF_UPDATE_BRANCH:-${QUORUM_BASE_BRANCH:-main}}"
CALLER_SELF_UPDATE_BRANCH=""
CALLER_SELF_UPDATE_SOURCE_DIR=""
EXPECT_VALUE_FOR=""

flag_value_error() {
  printf 'serve-supervisor.sh: %s requires one non-empty value\n' "$1" >&2
  exit 2
}

# Record a caller-supplied value for a flag the supervisor would otherwise
# append itself. Empty or repeated values are usage errors.
set_caller_value() {
  [ -n "$2" ] || flag_value_error "$1"
  case "$1" in
    --self-update-branch)
      [ -z "$CALLER_SELF_UPDATE_BRANCH" ] || flag_value_error "$1"
      CALLER_SELF_UPDATE_BRANCH="$2"
      ;;
    --self-update-source-dir)
      [ -z "$CALLER_SELF_UPDATE_SOURCE_DIR" ] || flag_value_error "$1"
      CALLER_SELF_UPDATE_SOURCE_DIR="$2"
      ;;
  esac
}

for arg in "$@"; do
  if [ -n "$EXPECT_VALUE_FOR" ]; then
    set_caller_value "$EXPECT_VALUE_FOR" "$arg"
    EXPECT_VALUE_FOR=""
    continue
  fi
  case "$arg" in
    --self-update-branch|--self-update-source-dir)
      EXPECT_VALUE_FOR="$arg"
      ;;
    --self-update-branch=*|--self-update-source-dir=*)
      set_caller_value "${arg%%=*}" "${arg#*=}"
      ;;
  esac
done
if [ -n "$EXPECT_VALUE_FOR" ]; then
  flag_value_error "$EXPECT_VALUE_FOR"
fi
if [ -n "$CALLER_SELF_UPDATE_BRANCH" ]; then
  SELF_UPDATE_BRANCH="$CALLER_SELF_UPDATE_BRANCH"
fi
# The daemon polls its configured self-update branch and source dir for build
# staleness. Supplying the resolved values keeps that poll aligned with this
# wrapper's rebuild branch and checkout. A caller-provided flag already
# supplies its value, so never append a duplicate rejected by the daemon CLI.
if [ -z "$CALLER_SELF_UPDATE_BRANCH" ]; then
  set -- "$@" --self-update-branch "$SELF_UPDATE_BRANCH"
fi
if [ -z "$CALLER_SELF_UPDATE_SOURCE_DIR" ]; then
  set -- "$@" --self-update-source-dir "$REPO_DIR"
fi
THRASH_MAX="${QUORUM_THRASH_MAX:-6}"
THRASH_WINDOW="${QUORUM_THRASH_WINDOW:-3600}"
BUILD_TIMEOUT="${QUORUM_BUILD_TIMEOUT:-300}"
# Must remain aligned with quorum::serve::EXIT_SELF_UPDATE. Keep this literal
# here: this POSIX shell wrapper intentionally has no dependency on the binary
# it is supervising.
SELF_UPDATE_EXIT_CODE=75

RESTART_TIMES=""
RESTART_COUNT=0
child=""
# Self-update lock state: LOCK_KIND is "flock" or "pidfile" while held, else "".
LOCK_KIND=""
LOCK_PATH=""
LOCK_FAIL_REASON=""

now_epoch() {
  date +%s
}

alert() {
  printf 'SUPERVISOR ALERT: %s\n' "$1" >&2
  printf '[supervisor] %s' "$1" | quorum post --agent supervisor --kind alert --body-stdin 2>/dev/null || true
}

if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD="timeout"
elif command -v gtimeout >/dev/null 2>&1; then
  TIMEOUT_CMD="gtimeout"
else
  TIMEOUT_CMD=""
fi

# Take the exclusive self-update lock scoped to REPO_DIR's git dir, waiting at
# most BUILD_TIMEOUT seconds. Returns 0 when held; 1 (with LOCK_FAIL_REASON)
# when it could not be taken — the caller must then skip the update section.
acquire_update_lock() {
  git_dir=$(git -C "$REPO_DIR" rev-parse --absolute-git-dir 2>/dev/null) || git_dir=""
  [ -n "$git_dir" ] || git_dir="$REPO_DIR/.git"
  if [ ! -d "$git_dir" ] || [ ! -w "$git_dir" ]; then
    LOCK_FAIL_REASON="git dir $git_dir is missing or not writable"
    return 1
  fi

  if command -v flock >/dev/null 2>&1; then
    LOCK_PATH="$git_dir/quorum-self-update.lock"
    if ! { : >> "$LOCK_PATH"; } 2>/dev/null; then
      LOCK_FAIL_REASON="cannot open lock file $LOCK_PATH"
      return 1
    fi
    # `command` keeps a redirection failure from exiting the shell.
    if ! command exec 9>>"$LOCK_PATH"; then
      LOCK_FAIL_REASON="cannot open lock file $LOCK_PATH"
      return 1
    fi
    # Wait in the background so INT/TERM interrupt `wait` promptly; the lock
    # belongs to the shared open file description on fd 9, which this shell
    # keeps after flock(1) exits.
    flock -w "$BUILD_TIMEOUT" 9 &
    child=$!
    lock_exit=0
    wait "$child" || lock_exit=$?
    child=""
    if [ "$lock_exit" -ne 0 ]; then
      exec 9>&-
      LOCK_FAIL_REASON="timed out after ${BUILD_TIMEOUT}s waiting for $LOCK_PATH"
      return 1
    fi
    LOCK_KIND=flock
    return 0
  fi

  printf 'SUPERVISOR WARNING: flock(1) not found — falling back to pid-file self-update lock\n' >&2
  LOCK_PATH="$git_dir/quorum-self-update.lock.pid"
  waited=0
  # noclobber (`set -C`) makes the shell itself open the file with
  # O_CREAT|O_EXCL, so exactly one concurrent creator wins regardless of the
  # installed coreutils (uutils mkdir 0.8.0 exits 0 on a racing EEXIST). The
  # subshell keeps noclobber out of this shell; $$ is still our pid there.
  while ! ( set -C; printf '%s\n' "$$" > "$LOCK_PATH" ) 2>/dev/null; do
    if [ "$waited" -ge "$BUILD_TIMEOUT" ]; then
      holder=$(cat "$LOCK_PATH" 2>/dev/null) || holder=""
      LOCK_FAIL_REASON="timed out after ${BUILD_TIMEOUT}s waiting for $LOCK_PATH (holder pid ${holder:-unknown}; remove the file if that supervisor is gone)"
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  LOCK_KIND=pidfile
  return 0
}

release_update_lock() {
  case "$LOCK_KIND" in
    flock)
      exec 9>&-
      ;;
    pidfile)
      # Remove the file only while it still names us; never another holder's.
      if [ "$(cat "$LOCK_PATH" 2>/dev/null)" = "$$" ]; then
        rm -f "$LOCK_PATH"
      fi
      ;;
  esac
  LOCK_KIND=""
}
# Runs on every exit, including the INT/TERM path below.
trap release_update_lock EXIT

forward_signal() {
  if [ -n "$child" ]; then
    kill -TERM "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  exit 143
}
trap forward_signal INT TERM

thrash_check() {
  now=$(now_epoch)
  cutoff=$((now - THRASH_WINDOW))
  new_times=""
  new_count=0
  for t in $RESTART_TIMES; do
    if [ "$t" -gt "$cutoff" ]; then
      new_times="$new_times $t"
      new_count=$((new_count + 1))
    fi
  done
  RESTART_TIMES="$new_times"
  RESTART_COUNT=$new_count
  if [ "$RESTART_COUNT" -ge "$THRASH_MAX" ]; then
    return 1
  fi
  RESTART_TIMES="$RESTART_TIMES $now"
  RESTART_COUNT=$((RESTART_COUNT + 1))
  return 0
}

while true; do
  "$SERVE_BIN" serve "$@" &
  child=$!
  code=0
  wait "$child" || code=$?
  child=""

  case $code in
    "$SELF_UPDATE_EXIT_CODE")
      if ! thrash_check; then
        alert "thrash guard: ${RESTART_COUNT} restarts in the last ${THRASH_WINDOW}s (max ${THRASH_MAX}) — holding on current binary"
        exit "$SELF_UPDATE_EXIT_CODE"
      fi

      printf 'SUPERVISOR: exit %s — self-update drain handoff; acquiring self-update lock\n' "$SELF_UPDATE_EXIT_CODE" >&2
      if ! acquire_update_lock; then
        alert "self-update lock unavailable: ${LOCK_FAIL_REASON} — relaunching OLD binary"
        continue
      fi

      # Children get fd 9 closed so a detached helper (git auto-gc, a build
      # cache server) cannot keep holding the flock after this section ends.
      printf 'SUPERVISOR: self-update lock held; fetching and rebuilding\n' >&2
      git -C "$REPO_DIR" fetch origin "$SELF_UPDATE_BRANCH" 2>&1 9>&-

      if ! git -C "$REPO_DIR" merge --ff-only origin/"$SELF_UPDATE_BRANCH" 2>&1 9>&-; then
        release_update_lock
        alert "fast-forward merge failed (dirty tree?) — relaunching OLD binary"
        continue
      fi

      # Build even when the merge was a no-op: another supervisor may already
      # have advanced the tree, and the cached dev-install.sh run installs and
      # verifies the binary this supervisor relaunches.
      if [ -n "$TIMEOUT_CMD" ]; then
        ( cd "$REPO_DIR" && "$TIMEOUT_CMD" "$BUILD_TIMEOUT" ./dev-install.sh ) 9>&-
      else
        ( cd "$REPO_DIR" && ./dev-install.sh ) 9>&-
      fi
      build_exit=$?
      release_update_lock

      if [ "$build_exit" -eq 0 ]; then
        printf 'SUPERVISOR: rebuild OK — relaunching\n' >&2
      elif [ "$build_exit" -eq 124 ]; then
        alert "self-update build TIMED OUT after ${BUILD_TIMEOUT}s — relaunching OLD binary"
      else
        alert "self-update build FAILED — relaunching OLD binary"
      fi
      ;;
    *)
      exit $code
      ;;
  esac
done
