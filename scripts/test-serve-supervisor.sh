#!/bin/sh
# test-serve-supervisor.sh — shell tests for serve-supervisor.sh
#
# Creates a temp directory with stub binaries to test the supervisor's behavior
# without touching the real quorum binary or repo.
#
# Usage:
#   scripts/test-serve-supervisor.sh

set -eu

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
SUPERVISOR="$SCRIPT_DIR/serve-supervisor.sh"

PASS=0
FAIL=0
TESTS=0
SUPERVISOR_ARGS=""

pass() { PASS=$((PASS + 1)); TESTS=$((TESTS + 1)); printf '  PASS: %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); TESTS=$((TESTS + 1)); printf '  FAIL: %s\n' "$1"; }

TMPDIR_TEST=$(mktemp -d)
cleanup() { rm -rf "$TMPDIR_TEST"; }
trap cleanup EXIT

make_stub_quorum() {
  cat > "$1" <<'STUB'
#!/bin/sh
# Reads exit codes from $QUORUM_TEST_SEQ, one per invocation
if [ ! -f "$QUORUM_TEST_SEQ" ]; then exit 1; fi
if [ -n "${QUORUM_TEST_ARGS:-}" ]; then
  printf '%s\n' "$*" >> "$QUORUM_TEST_ARGS"
fi
code=$(head -1 "$QUORUM_TEST_SEQ")
rest=$(tail -n +2 "$QUORUM_TEST_SEQ")
printf '%s\n' "$rest" > "$QUORUM_TEST_SEQ"
exit "$code"
STUB
  chmod +x "$1"
}

make_fake_repo() {
  git -C "$1" init -q 2>/dev/null
  git -C "$1" commit --allow-empty -m "init" -q 2>/dev/null
  git -C "$1" remote add origin "$1" 2>/dev/null || true
  git -C "$1" branch -M main 2>/dev/null || true
  git -C "$1" fetch origin main -q 2>/dev/null || true
}

# Run the supervisor with a stub quorum that exits with given codes in sequence.
# $1 = space-separated exit code sequence
# $2 = dev-install.sh exit code
# Remaining args: extra env vars as KEY=VALUE pairs
# Sets CAPTURED_EXIT and CAPTURED_OUTPUT.
capture_supervisor() {
  seq_codes="$1"
  dev_exit="$2"
  shift 2

  seq_file="$TMPDIR_TEST/seq_$$"
  for c in $seq_codes; do
    printf '%s\n' "$c"
  done > "$seq_file"

  repo_dir="$TMPDIR_TEST/repo_$$"
  mkdir -p "$repo_dir"
  make_fake_repo "$repo_dir"

  cat > "$repo_dir/dev-install.sh" <<DEVSTUB
#!/bin/sh
exit $dev_exit
DEVSTUB
  chmod +x "$repo_dir/dev-install.sh"

  stub_bin="$TMPDIR_TEST/stub-quorum"
  make_stub_quorum "$stub_bin"

  out_file="$TMPDIR_TEST/out_$$"
  args_file="$TMPDIR_TEST/args_$$"
  CAPTURED_EXIT=0

  QUORUM_REPO_DIR="$repo_dir" \
  QUORUM_SERVE_BIN="$stub_bin" \
  QUORUM_TEST_SEQ="$seq_file" \
  QUORUM_TEST_ARGS="$args_file" \
  "$@" \
  "$SUPERVISOR" $SUPERVISOR_ARGS > "$out_file" 2>&1 || CAPTURED_EXIT=$?

  CAPTURED_OUTPUT=$(cat "$out_file")
  CAPTURED_ARGS=$(cat "$args_file")

  rm -rf "$repo_dir" "$seq_file" "$out_file" "$args_file"
}

# === Tests ===

printf 'test-serve-supervisor: running tests\n\n'

# --- Test 0: contract alignment — SELF_UPDATE_EXIT_CODE matches daemon constant ---
printf 'test 0: contract alignment (SELF_UPDATE_EXIT_CODE = 75)\n'

script_code=$(grep '^SELF_UPDATE_EXIT_CODE=' "$SUPERVISOR" | head -1 | cut -d= -f2)
if [ "$script_code" = "75" ]; then pass "SELF_UPDATE_EXIT_CODE is 75"
else fail "SELF_UPDATE_EXIT_CODE is 75 (got $script_code)"; fi

# --- Test 1: non-75 exit propagates and stops ---
printf '\ntest 1: non-75 exit propagates\n'

capture_supervisor "0" "0"
if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "exit 0 propagated"
else fail "exit 0 propagated (got $CAPTURED_EXIT)"; fi

capture_supervisor "1" "0"
if [ "$CAPTURED_EXIT" -eq 1 ]; then pass "exit 1 propagated"
else fail "exit 1 propagated (got $CAPTURED_EXIT)"; fi

capture_supervisor "2" "0"
if [ "$CAPTURED_EXIT" -eq 2 ]; then pass "exit 2 propagated"
else fail "exit 2 propagated (got $CAPTURED_EXIT)"; fi

capture_supervisor "3" "0"
if [ "$CAPTURED_EXIT" -eq 3 ]; then pass "exit 3 propagated"
else fail "exit 3 propagated (got $CAPTURED_EXIT)"; fi

# --- Test 2: exit 75 → rebuild → relaunch ---
printf '\ntest 2: exit 75 triggers rebuild then relaunch\n'

capture_supervisor "75 0" "0"
if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "relaunched after exit 75 and exited cleanly"
else fail "relaunched after exit 75 (got exit $CAPTURED_EXIT)"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "self-update drain handoff"; then
  pass "logged self-update drain handoff message"
else fail "logged self-update drain handoff message"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "rebuild OK"; then
  pass "logged rebuild OK"
else fail "logged rebuild OK"; fi

# --- Test 3: exit 75 + build failure → alert + relaunch old binary ---
printf '\ntest 3: build failure relaunches old binary with alert\n'

capture_supervisor "75 0" "1"
if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "relaunched old binary after build failure"
else fail "relaunched old binary after build failure (got exit $CAPTURED_EXIT)"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "SUPERVISOR ALERT.*build FAILED"; then
  pass "alerted on build failure"
else fail "alerted on build failure"; fi

# --- Test 4: multiple exit-75 cycles ---
printf '\ntest 4: multiple exit-75 cycles work\n'

capture_supervisor "75 75 75 0" "0"
if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "survived 3 successive exit-75 restarts"
else fail "survived 3 successive exit-75 restarts (got exit $CAPTURED_EXIT)"; fi

# --- Test 5: thrash guard trips at threshold ---
printf '\ntest 5: thrash guard (max=6)\n'

# 7 exit-75s — the 7th triggers the guard (6 restarts already recorded)
capture_supervisor "75 75 75 75 75 75 75 0" "0" \
  env QUORUM_THRASH_MAX=6 QUORUM_THRASH_WINDOW=3600
if [ "$CAPTURED_EXIT" -eq 75 ]; then pass "thrash guard stopped restarts at max"
else fail "thrash guard stopped restarts at max (got exit $CAPTURED_EXIT)"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "thrash guard"; then
  pass "thrash guard alert logged"
else fail "thrash guard alert logged"; fi

# --- Test 6: thrash guard with lower threshold ---
printf '\ntest 6: thrash guard (max=2)\n'

capture_supervisor "75 75 75 0" "0" \
  env QUORUM_THRASH_MAX=2 QUORUM_THRASH_WINDOW=3600
if [ "$CAPTURED_EXIT" -eq 75 ]; then pass "thrash guard trips at max=2"
else fail "thrash guard trips at max=2 (got exit $CAPTURED_EXIT)"; fi

# --- Test 7: build failure then success on next cycle ---
printf '\ntest 7: build failure then success on next cycle\n'

seq_file="$TMPDIR_TEST/seq_t7"
printf '75\n75\n0\n' > "$seq_file"

repo_dir="$TMPDIR_TEST/repo_t7"
mkdir -p "$repo_dir"
make_fake_repo "$repo_dir"

counter_file="$TMPDIR_TEST/counter_t7"
rm -f "$counter_file"

cat > "$repo_dir/dev-install.sh" <<COUNTERSTUB
#!/bin/sh
if [ -f "$counter_file" ]; then
  count=\$(cat "$counter_file")
else
  count=0
fi
count=\$((count + 1))
printf '%s' "\$count" > "$counter_file"
if [ "\$count" -eq 1 ]; then exit 1; fi
exit 0
COUNTERSTUB
chmod +x "$repo_dir/dev-install.sh"

stub_bin="$TMPDIR_TEST/stub-quorum"
make_stub_quorum "$stub_bin"

out_file="$TMPDIR_TEST/out_t7"
CAPTURED_EXIT=0
QUORUM_REPO_DIR="$repo_dir" \
QUORUM_SERVE_BIN="$stub_bin" \
QUORUM_TEST_SEQ="$seq_file" \
"$SUPERVISOR" > "$out_file" 2>&1 || CAPTURED_EXIT=$?

CAPTURED_OUTPUT=$(cat "$out_file")

if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "recovered after initial build failure"
else fail "recovered after initial build failure (got exit $CAPTURED_EXIT)"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "build FAILED"; then
  pass "alerted on first build failure"
else fail "alerted on first build failure"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "rebuild OK"; then
  pass "logged rebuild OK on second attempt"
else fail "logged rebuild OK on second attempt"; fi

rm -rf "$repo_dir" "$seq_file" "$out_file" "$counter_file"

# --- Test 8: SIGTERM forwarded to child; both exit ---
printf '\ntest 8: SIGTERM forwarded to child\n'

seq_file="$TMPDIR_TEST/seq_t8"
: > "$seq_file"

repo_dir="$TMPDIR_TEST/repo_t8"
mkdir -p "$repo_dir"
make_fake_repo "$repo_dir"
cat > "$repo_dir/dev-install.sh" <<'STUB'
#!/bin/sh
exit 0
STUB
chmod +x "$repo_dir/dev-install.sh"

long_stub="$TMPDIR_TEST/stub-quorum-long"
child_pid_file="$TMPDIR_TEST/child_pid_t8"
cat > "$long_stub" <<LONGSTUB
#!/bin/sh
printf '%s' "\$\$" > "$child_pid_file"
trap 'exit 0' TERM
while true; do sleep 1; done
LONGSTUB
chmod +x "$long_stub"

out_file="$TMPDIR_TEST/out_t8"
QUORUM_REPO_DIR="$repo_dir" \
QUORUM_SERVE_BIN="$long_stub" \
QUORUM_TEST_SEQ="$seq_file" \
"$SUPERVISOR" > "$out_file" 2>&1 &
supervisor_pid=$!

attempts=0
while [ ! -f "$child_pid_file" ] && [ "$attempts" -lt 20 ]; do
  sleep 0.1
  attempts=$((attempts + 1))
done

if [ -f "$child_pid_file" ]; then
  child_pid=$(cat "$child_pid_file")

  kill -TERM "$supervisor_pid" 2>/dev/null
  sup_exit=0
  wait "$supervisor_pid" 2>/dev/null || sup_exit=$?

  if [ "$sup_exit" -eq 143 ]; then pass "supervisor exited 143 on SIGTERM"
  else fail "supervisor exited 143 on SIGTERM (got $sup_exit)"; fi

  if ! kill -0 "$child_pid" 2>/dev/null; then pass "child process exited after SIGTERM"
  else
    fail "child process exited after SIGTERM (still running)"
    kill -9 "$child_pid" 2>/dev/null || true
  fi
else
  fail "supervisor exited 143 on SIGTERM (child never started)"
  fail "child process exited after SIGTERM (child never started)"
  kill "$supervisor_pid" 2>/dev/null || true
  wait "$supervisor_pid" 2>/dev/null || true
fi

rm -rf "$repo_dir" "$seq_file" "$out_file" "$child_pid_file" "$long_stub"

# --- Test 9: self-update branch controls fast-forward and daemon polling ---
printf '\ntest 9: self-update branch controls fast-forward and daemon polling\n'

repo_dir="$TMPDIR_TEST/repo_t10"
mkdir -p "$repo_dir"
git -C "$repo_dir" init -q
git -C "$repo_dir" commit --allow-empty -m "init" -q
git -C "$repo_dir" branch -M main

bare_dir="$TMPDIR_TEST/bare_t10"
git clone --bare -q "$repo_dir" "$bare_dir" 2>/dev/null
git -C "$repo_dir" remote add origin "$bare_dir" 2>/dev/null || true
git -C "$repo_dir" fetch origin main -q 2>/dev/null

git -C "$repo_dir" checkout -b self-update -q 2>/dev/null
git -C "$repo_dir" commit --allow-empty -m "advance" -q
git -C "$repo_dir" push origin self-update -q 2>/dev/null
git -C "$repo_dir" checkout main -q 2>/dev/null
pre_sha=$(git -C "$repo_dir" rev-parse HEAD)
expected_sha=$(git -C "$repo_dir" rev-parse origin/self-update)

seq_file="$TMPDIR_TEST/seq_t10"
printf '75\n0\n' > "$seq_file"

cat > "$repo_dir/dev-install.sh" <<'STUB'
#!/bin/sh
exit 0
STUB
chmod +x "$repo_dir/dev-install.sh"

stub_bin="$TMPDIR_TEST/stub-quorum"
make_stub_quorum "$stub_bin"

out_file="$TMPDIR_TEST/out_t10"
CAPTURED_EXIT=0
QUORUM_REPO_DIR="$repo_dir" \
QUORUM_SERVE_BIN="$stub_bin" \
QUORUM_TEST_SEQ="$seq_file" \
QUORUM_TEST_ARGS="$TMPDIR_TEST/args_t10" \
QUORUM_SELF_UPDATE_BRANCH=self-update \
QUORUM_BASE_BRANCH=ignored-legacy \
"$SUPERVISOR" > "$out_file" 2>&1 || CAPTURED_EXIT=$?

CAPTURED_OUTPUT=$(cat "$out_file")
post_sha=$(git -C "$repo_dir" rev-parse HEAD)

if [ "$pre_sha" != "$post_sha" ] && [ "$post_sha" = "$expected_sha" ]; then pass "self-update branch fast-forwarded"
else fail "self-update branch fast-forwarded (got $post_sha)"; fi

if grep -qxF "serve --self-update-branch self-update --self-update-source-dir $repo_dir" "$TMPDIR_TEST/args_t10"; then
  pass "daemon staleness branch matches self-update branch"
else fail "daemon staleness branch matches self-update branch"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "rebuild OK"; then
  pass "rebuild succeeded after fast-forward"
else fail "rebuild succeeded after fast-forward"; fi

rm -rf "$repo_dir" "$bare_dir" "$seq_file" "$out_file" "$TMPDIR_TEST/args_t10"

# --- Test 10: QUORUM_BASE_BRANCH remains the legacy self-update fallback ---
printf '\ntest 10: legacy base-branch override selects self-update branch\n'

repo_dir="$TMPDIR_TEST/repo_t10"
mkdir -p "$repo_dir"
git -C "$repo_dir" init -q
git -C "$repo_dir" commit --allow-empty -m "init" -q
git -C "$repo_dir" branch -M main

bare_dir="$TMPDIR_TEST/bare_t10"
git clone --bare -q "$repo_dir" "$bare_dir" 2>/dev/null
git -C "$repo_dir" remote add origin "$bare_dir" 2>/dev/null || true
git -C "$repo_dir" fetch origin main -q 2>/dev/null

git -C "$repo_dir" checkout -b legacy-base -q 2>/dev/null
git -C "$repo_dir" commit --allow-empty -m "legacy advance" -q
git -C "$repo_dir" push origin legacy-base -q 2>/dev/null
git -C "$repo_dir" checkout main -q 2>/dev/null
expected_sha=$(git -C "$repo_dir" rev-parse origin/legacy-base)

seq_file="$TMPDIR_TEST/seq_t10"
printf '75\n0\n' > "$seq_file"

cat > "$repo_dir/dev-install.sh" <<'STUB'
#!/bin/sh
exit 0
STUB
chmod +x "$repo_dir/dev-install.sh"

stub_bin="$TMPDIR_TEST/stub-quorum"
make_stub_quorum "$stub_bin"

out_file="$TMPDIR_TEST/out_t10"
CAPTURED_EXIT=0
QUORUM_REPO_DIR="$repo_dir" \
QUORUM_SERVE_BIN="$stub_bin" \
QUORUM_TEST_SEQ="$seq_file" \
QUORUM_TEST_ARGS="$TMPDIR_TEST/args_t10" \
QUORUM_BASE_BRANCH=legacy-base \
"$SUPERVISOR" > "$out_file" 2>&1 || CAPTURED_EXIT=$?

post_sha=$(git -C "$repo_dir" rev-parse HEAD)
if [ "$CAPTURED_EXIT" -eq 0 ] && [ "$post_sha" = "$expected_sha" ]; then pass "legacy base branch fast-forwarded"
else fail "legacy base branch fast-forwarded"; fi

if grep -qxF "serve --self-update-branch legacy-base --self-update-source-dir $repo_dir" "$TMPDIR_TEST/args_t10"; then
  pass "legacy branch also configures daemon staleness"
else fail "legacy branch also configures daemon staleness"; fi

rm -rf "$repo_dir" "$bare_dir" "$seq_file" "$out_file" "$TMPDIR_TEST/args_t10"

# --- Test 11: a caller-supplied branch is forwarded exactly once ---
printf '\ntest 11: caller-supplied self-update branch\n'

SUPERVISOR_ARGS='--self-update-branch caller-update'
capture_supervisor "0" "0" env QUORUM_SELF_UPDATE_BRANCH=ignored-env
SUPERVISOR_ARGS=""

if [ "$CAPTURED_EXIT" -eq 0 ]; then
  pass "caller-supplied self-update branch launches without exit 2"
else fail "caller-supplied self-update branch launches without exit 2 (got exit $CAPTURED_EXIT)"; fi

if [ "$CAPTURED_ARGS" = "serve --self-update-branch caller-update --self-update-source-dir $repo_dir" ]; then
  pass "caller-supplied self-update branch is forwarded exactly once"
else fail "caller-supplied self-update branch is forwarded exactly once (got $CAPTURED_ARGS)"; fi

# --- Test 12: fast-forward merge failure alerts and relaunches old binary ---
printf '\ntest 12: fast-forward merge failure alerts and continues\n'

repo_dir="$TMPDIR_TEST/repo_t10b"
mkdir -p "$repo_dir"
git -C "$repo_dir" init -q
git -C "$repo_dir" commit --allow-empty -m "init" -q
git -C "$repo_dir" branch -M main

bare_dir="$TMPDIR_TEST/bare_t10b"
git clone --bare -q "$repo_dir" "$bare_dir" 2>/dev/null
git -C "$repo_dir" remote add origin "$bare_dir" 2>/dev/null || true
git -C "$repo_dir" fetch origin main -q 2>/dev/null

# Create a divergent history that can't fast-forward
git -C "$repo_dir" commit --allow-empty -m "local diverge" -q
git -C "$repo_dir" checkout -b tmp-div -q 2>/dev/null
git -C "$repo_dir" reset --hard HEAD~1 -q
git -C "$repo_dir" commit --allow-empty -m "remote diverge" -q
git -C "$repo_dir" push origin tmp-div:main -f -q 2>/dev/null
git -C "$repo_dir" checkout main -q 2>/dev/null

seq_file="$TMPDIR_TEST/seq_t10b"
printf '75\n0\n' > "$seq_file"

cat > "$repo_dir/dev-install.sh" <<'STUB'
#!/bin/sh
exit 0
STUB
chmod +x "$repo_dir/dev-install.sh"

stub_bin="$TMPDIR_TEST/stub-quorum"
make_stub_quorum "$stub_bin"

out_file="$TMPDIR_TEST/out_t10b"
CAPTURED_EXIT=0
QUORUM_REPO_DIR="$repo_dir" \
QUORUM_SERVE_BIN="$stub_bin" \
QUORUM_TEST_SEQ="$seq_file" \
"$SUPERVISOR" > "$out_file" 2>&1 || CAPTURED_EXIT=$?

CAPTURED_OUTPUT=$(cat "$out_file")

if [ "$CAPTURED_EXIT" -eq 0 ]; then pass "continued after merge failure"
else fail "continued after merge failure (got exit $CAPTURED_EXIT)"; fi

if printf '%s' "$CAPTURED_OUTPUT" | grep -q "SUPERVISOR ALERT.*fast-forward merge failed"; then
  pass "alerted on merge failure"
else fail "alerted on merge failure"; fi

rm -rf "$repo_dir" "$bare_dir" "$seq_file" "$out_file"

# --- Test 13: self-update source dir forwarding ---
printf '\ntest 13: self-update source dir forwarding\n'

capture_supervisor "0" "0"
if [ "$CAPTURED_ARGS" = "serve --self-update-branch main --self-update-source-dir $repo_dir" ]; then
  pass "REPO_DIR forwarded as --self-update-source-dir by default"
else fail "REPO_DIR forwarded as --self-update-source-dir by default (got $CAPTURED_ARGS)"; fi

SUPERVISOR_ARGS='--self-update-source-dir /caller/src'
capture_supervisor "0" "0"
SUPERVISOR_ARGS=""
if [ "$CAPTURED_EXIT" -eq 0 ] && [ "$CAPTURED_ARGS" = 'serve --self-update-source-dir /caller/src --self-update-branch main' ]; then
  pass "caller-supplied source dir (separate value) forwarded exactly once"
else fail "caller-supplied source dir (separate value) forwarded exactly once (exit $CAPTURED_EXIT, got $CAPTURED_ARGS)"; fi

SUPERVISOR_ARGS='--self-update-source-dir=/caller/src'
capture_supervisor "0" "0"
SUPERVISOR_ARGS=""
if [ "$CAPTURED_EXIT" -eq 0 ] && [ "$CAPTURED_ARGS" = 'serve --self-update-source-dir=/caller/src --self-update-branch main' ]; then
  pass "caller-supplied source dir (= form) forwarded exactly once"
else fail "caller-supplied source dir (= form) forwarded exactly once (exit $CAPTURED_EXIT, got $CAPTURED_ARGS)"; fi

for bad in '--self-update-source-dir' '--self-update-source-dir=' \
           '--self-update-source-dir=/a --self-update-source-dir /b'; do
  bad_exit=0
  QUORUM_SERVE_BIN=/nonexistent "$SUPERVISOR" $bad >/dev/null 2>&1 || bad_exit=$?
  if [ "$bad_exit" -eq 2 ]; then pass "rejects bad source-dir usage: $bad"
  else fail "rejects bad source-dir usage: $bad (got exit $bad_exit)"; fi
done

# --- Concurrency helpers ---
# Seconds each fake build sleeps. With whole-second `date +%s` timing an
# overlapping pair measures at most STUB_BUILD_SLEEP + 1 and a serialized pair
# at least 2 * STUB_BUILD_SLEEP; 2 keeps those ranges disjoint.
STUB_BUILD_SLEEP=2

# Fake dev-install.sh that records each entry and detects overlapping entry
# with an exclusive marker file created by the shell's noclobber
# O_CREAT|O_EXCL open (not an external mkdir, whose exclusivity under
# concurrency varies by implementation). $1 = repo dir, $2 = state dir.
make_overlap_detecting_install() {
  cat > "$1/dev-install.sh" <<OVERLAPSTUB
#!/bin/sh
if ! ( set -C; : > "$2/inside" ) 2>/dev/null; then
  printf 'overlap\n' >> "$2/overlap"
fi
printf 'run\n' >> "$2/runs"
sleep $STUB_BUILD_SLEEP
rm -f "$2/inside"
exit 0
OVERLAPSTUB
  chmod +x "$1/dev-install.sh"
}

# PATH directory exposing the tools the supervisor and stubs need, minus flock.
NOFLOCK_BIN="$TMPDIR_TEST/noflock-bin"
mkdir -p "$NOFLOCK_BIN"
for tool in sh git date timeout sleep mkdir rmdir rm cat dirname head tail \
            env printf touch mv ls cp sed tr basename uname id; do
  tool_path=$(command -v "$tool" 2>/dev/null) || continue
  case "$tool_path" in /*) ln -sf "$tool_path" "$NOFLOCK_BIN/$tool" ;; esac
done

# Run two supervisors concurrently against one repo, each handling exit 75
# then exiting 0. $1 = label, $2 = PATH to use.
run_concurrent_pair() {
  label="$1"
  run_path="$2"
  repo_dir="$TMPDIR_TEST/repo_$label"
  state_dir="$TMPDIR_TEST/state_$label"
  mkdir -p "$repo_dir" "$state_dir"
  make_fake_repo "$repo_dir"
  make_overlap_detecting_install "$repo_dir" "$state_dir"
  stub_bin="$TMPDIR_TEST/stub-quorum"
  make_stub_quorum "$stub_bin"
  printf '75\n0\n' > "$state_dir/seq_a"
  printf '75\n0\n' > "$state_dir/seq_b"

  pair_start=$(date +%s)
  PATH="$run_path" QUORUM_REPO_DIR="$repo_dir" QUORUM_SERVE_BIN="$stub_bin" \
    QUORUM_TEST_SEQ="$state_dir/seq_a" QUORUM_BUILD_TIMEOUT=30 \
    "$SUPERVISOR" > "$state_dir/out_a" 2>&1 &
  pid_a=$!
  PATH="$run_path" QUORUM_REPO_DIR="$repo_dir" QUORUM_SERVE_BIN="$stub_bin" \
    QUORUM_TEST_SEQ="$state_dir/seq_b" QUORUM_BUILD_TIMEOUT=30 \
    "$SUPERVISOR" > "$state_dir/out_b" 2>&1 &
  pid_b=$!
  exit_a=0; wait "$pid_a" || exit_a=$?
  exit_b=0; wait "$pid_b" || exit_b=$?
  pair_elapsed=$(( $(date +%s) - pair_start ))

  if [ "$exit_a" -eq 0 ] && [ "$exit_b" -eq 0 ]; then pass "$label: both supervisors relaunched and exited cleanly"
  else fail "$label: both supervisors relaunched and exited cleanly (got $exit_a/$exit_b)"; fi

  if grep -q "rebuild OK" "$state_dir/out_a" && grep -q "rebuild OK" "$state_dir/out_b"; then
    pass "$label: both supervisors relaunch on the rebuilt binary"
  else fail "$label: both supervisors relaunch on the rebuilt binary"; fi

  runs=$(grep -c run "$state_dir/runs" 2>/dev/null || true)
  if [ "$runs" = "2" ]; then pass "$label: dev-install.sh ran once per supervisor (no-op merge still builds)"
  else fail "$label: dev-install.sh ran once per supervisor (got ${runs:-0})"; fi

  if [ ! -f "$state_dir/overlap" ]; then pass "$label: fetch/merge/build sections never overlapped"
  else fail "$label: fetch/merge/build sections never overlapped"; fi

  # Serialized builds take >= 2 * STUB_BUILD_SLEEP; an overlapping pair finishes
  # in about STUB_BUILD_SLEEP, so a non-exclusive lock fails here every run.
  min_elapsed=$((2 * STUB_BUILD_SLEEP))
  if [ "$pair_elapsed" -ge "$min_elapsed" ]; then pass "$label: builds ran one after the other (${pair_elapsed}s >= ${min_elapsed}s)"
  else fail "$label: builds ran one after the other (${pair_elapsed}s < ${min_elapsed}s)"; fi

  if ! grep -q "SUPERVISOR ALERT" "$state_dir/out_a" "$state_dir/out_b"; then pass "$label: no alerts raised"
  else fail "$label: no alerts raised"; fi
}

# --- Test 14: concurrent exit-75 handling is serialized by flock ---
printf '\ntest 14: concurrent supervisors serialize self-update (flock)\n'

if command -v flock >/dev/null 2>&1; then
  run_concurrent_pair flock "$PATH"
  if [ -f "$repo_dir/.git/quorum-self-update.lock" ]; then pass "flock: lock file lives under REPO_DIR/.git"
  else fail "flock: lock file lives under REPO_DIR/.git"; fi
  rm -rf "$repo_dir" "$state_dir"
else
  printf '  SKIP: flock(1) not installed\n'
fi

# --- Test 15: concurrent exit-75 handling without flock uses the pid-file lock ---
printf '\ntest 15: concurrent supervisors serialize self-update (no flock, pid-file lock)\n'

run_concurrent_pair noflock "$NOFLOCK_BIN"
if grep -q "flock(1) not found" "$state_dir/out_a"; then pass "noflock: warned about missing flock"
else fail "noflock: warned about missing flock"; fi
if [ ! -e "$repo_dir/.git/quorum-self-update.lock.pid" ]; then pass "noflock: pid-file lock released"
else fail "noflock: pid-file lock released"; fi
rm -rf "$repo_dir" "$state_dir"

# --- Lock-timeout helper ---
# $1 = label, $2 = PATH. Caller holds the lock. Runs one supervisor with a 1s
# build timeout; expects the relaunch-OLD alert and no build.
run_lock_timeout() {
  label="$1"
  run_path="$2"
  out_file="$TMPDIR_TEST/out_$label"
  printf '75\n0\n' > "$state_dir/seq"
  timeout_exit=0
  PATH="$run_path" QUORUM_REPO_DIR="$repo_dir" QUORUM_SERVE_BIN="$TMPDIR_TEST/stub-quorum" \
    QUORUM_TEST_SEQ="$state_dir/seq" QUORUM_BUILD_TIMEOUT=1 \
    "$SUPERVISOR" > "$out_file" 2>&1 || timeout_exit=$?

  if [ "$timeout_exit" -eq 0 ]; then pass "$label: relaunched OLD binary after lock timeout"
  else fail "$label: relaunched OLD binary after lock timeout (got exit $timeout_exit)"; fi

  if grep -q "SUPERVISOR ALERT: self-update lock unavailable.*relaunching OLD binary" "$out_file"; then
    pass "$label: alerted on lock timeout"
  else fail "$label: alerted on lock timeout"; fi

  if [ ! -f "$state_dir/runs" ]; then pass "$label: update section never ran unlocked"
  else fail "$label: update section never ran unlocked"; fi
  LOCK_TIMEOUT_OUTPUT=$(cat "$out_file")
  rm -f "$out_file"
}

# --- Test 16: flock acquisition timeout takes the relaunch-OLD alert path ---
printf '\ntest 16: flock acquisition timeout\n'

if command -v flock >/dev/null 2>&1; then
  repo_dir="$TMPDIR_TEST/repo_t16"
  state_dir="$TMPDIR_TEST/state_t16"
  mkdir -p "$repo_dir" "$state_dir"
  make_fake_repo "$repo_dir"
  make_overlap_detecting_install "$repo_dir" "$state_dir"
  flock "$repo_dir/.git/quorum-self-update.lock" sleep 10 &
  holder_pid=$!
  sleep 0.3
  run_lock_timeout flock "$PATH"
  kill "$holder_pid" 2>/dev/null || true
  wait "$holder_pid" 2>/dev/null || true
  rm -rf "$repo_dir" "$state_dir"
else
  printf '  SKIP: flock(1) not installed\n'
fi

# --- Test 17: pid-file lock acquisition timeout takes the relaunch-OLD alert path ---
printf '\ntest 17: pid-file lock acquisition timeout\n'

repo_dir="$TMPDIR_TEST/repo_t17"
state_dir="$TMPDIR_TEST/state_t17"
mkdir -p "$repo_dir" "$state_dir"
make_fake_repo "$repo_dir"
make_overlap_detecting_install "$repo_dir" "$state_dir"
printf '424242\n' > "$repo_dir/.git/quorum-self-update.lock.pid"
run_lock_timeout noflock "$NOFLOCK_BIN"
if printf '%s\n' "$LOCK_TIMEOUT_OUTPUT" | grep -q "holder pid 424242"; then pass "noflock: timeout alert names the holder pid"
else fail "noflock: timeout alert names the holder pid"; fi
if [ "$(cat "$repo_dir/.git/quorum-self-update.lock.pid" 2>/dev/null)" = "424242" ]; then
  pass "noflock: another holder's lock is left intact"
else fail "noflock: another holder's lock is left intact"; fi
rm -rf "$repo_dir" "$state_dir"

# --- Test 18: SIGTERM while holding the pid-file lock releases it ---
printf '\ntest 18: SIGTERM during locked build releases pid-file lock\n'

repo_dir="$TMPDIR_TEST/repo_t18"
state_dir="$TMPDIR_TEST/state_t18"
mkdir -p "$repo_dir" "$state_dir"
make_fake_repo "$repo_dir"
make_overlap_detecting_install "$repo_dir" "$state_dir"
printf '75\n0\n' > "$state_dir/seq"
PATH="$NOFLOCK_BIN" QUORUM_REPO_DIR="$repo_dir" QUORUM_SERVE_BIN="$TMPDIR_TEST/stub-quorum" \
  QUORUM_TEST_SEQ="$state_dir/seq" QUORUM_BUILD_TIMEOUT=30 \
  "$SUPERVISOR" > "$state_dir/out" 2>&1 &
supervisor_pid=$!
attempts=0
while [ ! -f "$state_dir/inside" ] && [ "$attempts" -lt 50 ]; do
  sleep 0.1
  attempts=$((attempts + 1))
done
if [ "$(cat "$repo_dir/.git/quorum-self-update.lock.pid" 2>/dev/null)" = "$supervisor_pid" ]; then
  pass "pid-file lock held during build, naming the supervisor"
else fail "pid-file lock held during build, naming the supervisor"; fi
kill -TERM "$supervisor_pid" 2>/dev/null || true
sup_exit=0
wait "$supervisor_pid" 2>/dev/null || sup_exit=$?
if [ "$sup_exit" -eq 143 ]; then pass "supervisor exited 143 on SIGTERM during build"
else fail "supervisor exited 143 on SIGTERM during build (got $sup_exit)"; fi
if [ ! -e "$repo_dir/.git/quorum-self-update.lock.pid" ]; then pass "pid-file lock released on signal exit"
else fail "pid-file lock released on signal exit"; fi
rm -rf "$repo_dir" "$state_dir"

# === Summary ===
printf '\n--- Results: %s tests, %s passed, %s failed ---\n' "$TESTS" "$PASS" "$FAIL"

if [ "$FAIL" -gt 0 ]; then
  exit 1
fi
exit 0
