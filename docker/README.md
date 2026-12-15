# Container image

The root `Dockerfile` builds the generic public `linux/amd64` Quorum service
image. Pinned `tini` is PID 1. The default command initializes durable state,
then supervises one `quorum serve` authority and one loopback-only `quorum web`
process without respawning either child.

## Build and verify

Build from the repository root so `.dockerignore` bounds the context:

```sh
docker buildx build --load --platform linux/amd64 --tag quorum:local .
./docker/verify.sh quorum:local
```

Verification checks the image architecture, pinned tools and Codex checksum,
host-side supervisor behavior, fresh Codex routing, and real-container service,
shutdown, bind-collision, and daemon-lock behavior. It requires Docker buildx
and `sqlite3` on the host.

The build pins the Debian base digest, Rust builder, direct `git`, `gh`, and
`tini` packages, and the Codex release and archive checksum. A wrong
`CODEX_SHA256` fails before extraction. The provider and base packages are
upgraded by rebuilding the image.

The runtime stage uses a digest-pinned Debian 13 (trixie) base so the image
ships git 2.47 from the distribution's security-supported stable suite. The
sandboxed workspace's hardened git requires at least git 2.43: below it,
clone-mode `quorum serve` exits 2 and linked mode logs a warning. Debian 12's
git 2.39 is below that floor. The Rust builder stays on bookworm; its binary
needs only the older glibc, which trixie's newer glibc provides.

The image carries OCI `source`, `version`, `revision`, `licenses`, and
`description` labels. `version` and `revision` come from the `QUORUM_VERSION`
and `QUORUM_REVISION` build args; a plain local build labels them `dev` and
`unknown`.

`docker/pin-check.sh` fails on mutable build inputs: a `FROM` or `# syntax=`
reference without an `@sha256` digest, an unpinned `ca-certificates`, `git`,
`gh`, or `tini` package, a non-exact `CODEX_VERSION`, or a missing or all-zero
`CODEX_SHA256`. Workflow files passed as arguments must pin every `uses:` to a
full 40-hex commit SHA. `verify.sh` runs `pin-check_test.sh` and `pin-check.sh`
(Dockerfile mode), so the CI container job enforces both without a workflow
change. `docker/content-verify.sh IMAGE` (also run by `verify.sh`)
fails on a non-`linux/amd64` image, missing labels, a missing Quorum
`LICENSE` or Codex `LICENSE`/`NOTICE`, credential-like or hosting/tenancy
values in the image config or `docker history`, VCS metadata, Rust sources,
Cargo output, local databases, credential files, or private keys in the image
filesystem, a build context that admits such inputs or exceeds 32 MiB, and a
`git --version` below the 2.43 floor or one it cannot parse. `verify.sh` also
builds derived images with a fake older `git` and requires that check to reject
them.
Its credential and tenancy detection matches name and value patterns, so it
catches common shapes, not every possible secret.

## Deploy a published image by digest

Self-hosting runs the published `linux/amd64` image, pulled only by its
immutable manifest digest — never by a mutable tag — so what you run is
exactly what was verified.

Every `v<version>` release tag runs `release.yml`, which builds the binary
tarballs and also calls `container-publish.yml` and `container-promote.yml`
(see "Publishing a release" below). A release whose container promotion did
not complete, and any release cut before this wiring, has no recorded digest.
Check a given release before relying on this section:

```sh
gh release view v<version> --repo ag2trust/quorum --json body -q .body
```

Each promoted release's notes record its digest, pull command, and tags
between `<!-- quorum-container-image:begin -->` and `...end -->` markers
(see "Publishing a release" below).

Before pulling, verify the release's provenance (SLSA) and SBOM attestations
with a current `gh` on the host, not inside the image you are checking. Run it
with the digest and source revision from the release notes:

```sh
gh attestation verify "oci://ghcr.io/ag2trust/quorum@sha256:<64 hex>" \
  --repo ag2trust/quorum \
  --signer-workflow ag2trust/quorum/.github/workflows/container-publish.yml \
  --source-digest <40-hex source revision> \
  --predicate-type https://slsa.dev/provenance/v1
```

Repeat with `--predicate-type https://spdx.dev/Document/v2.3` (or `v2.2`, or
`https://cyclonedx.org/bom` for a CycloneDX SBOM) to verify the SBOM
attestation. These are the same attestation checks `docker/release-verify.sh`
runs; that script also independently confirms, by inspecting the registry
manifest and the pulled image, that the digest names exactly one
`linux/amd64` image manifest (never a multi-arch index) whose config digest,
`org.opencontainers.image.*` labels (`source`, `revision`, `version`,
`licenses`, `description`), and architecture match the release being
verified, and then runs a bounded service check — starting one container
from that digest and requiring `quorum-health readiness` to report ready
before a deadline.

Then pull and run by digest, continuing with "Prepare and run" below in place
of a locally built `quorum:local` tag:

```sh
docker pull ghcr.io/ag2trust/quorum@sha256:<64 hex>
docker run -d --name quorum-prod \
  -e QUORUM_REPO=owner/name \
  -v /host/quorum-data:/data \
  ghcr.io/ag2trust/quorum@sha256:<64 hex>
```

There is no multi-arch manifest to select from: the image is `linux/amd64`
only.

## Prepare and run

Use one writable volume at `/data`. Before the first run, place the managed Git
checkout at `/data/repos/project`; the service deliberately does not clone a
repository. Its `.git` entry may be a directory or linked-worktree file, but it
must identify a valid checkout. The daemon pushes only to `remote_url` in the
serve config, or else to the single `remote.origin.url` it derives from
`/data/repos/project/.git/config` at startup (an `https://`, `ssh://`,
`user@host:path`, or `file://` URL). A checkout whose `.git` is a
linked-worktree file, or that has no usable `origin`, needs `remote_url` set;
otherwise `serve` exits 2. The mounted directory must be writable by numeric
UID/GID `10001:10001`.

```sh
docker run --rm \
  -e QUORUM_REPO=owner/name \
  -v /host/quorum-data:/data \
  quorum:local
```

`QUORUM_REPO` must be a nonempty `owner/name`. On every start, the entrypoint
prepares `/data/worktrees` and `/data/quorum/logs`, then runs idempotent
`quorum init` from `/data/quorum/init`, outside the managed checkout. Persistent
state is namespaced below `/data/quorum` through `QUORUM_HOME`.

For a fresh repository identity, the image atomically installs a Codex-only
routing file at `/data/quorum/serve/<owner>__<name>.toml`; every managed role
selects the bundled Codex CLI. It also sets a placeholder `[commit_identity]`
(`Quorum <quorum@localhost>`) for the daemon's own merge commits, because the
image has no global git identity and `quorum serve` refuses to start without
one; edit it to the identity those merges should carry. An existing file at
that path is never overwritten, so an existing config without
`[commit_identity]` needs the table added. Set `QUORUM_SERVE_CONFIG` to use
another persistent file.

### Credentials

The image contains no provider or GitHub credentials; inject them at runtime
as environment variables, for example `-e GH_TOKEN=... -e
OPENAI_API_KEY=...`. `quorum serve` reads `GH_TOKEN`/`GITHUB_TOKEN` for
GitHub access and passes provider credentials through to the Codex CLI it
spawns.

Codex itself keeps its own config and login credentials under `$CODEX_HOME`
(default `$HOME/.codex`, i.e. `/home/quorum/.codex` with this image's `HOME`).
That default path is outside `/data`, so it does not survive container
replacement unless you mount it yourself. Either bind-mount a host directory
there directly — like `/data`, it must be writable by numeric UID/GID
`10001:10001`:

```sh
docker run --rm \
  -e QUORUM_REPO=owner/name \
  -v /host/quorum-data:/data \
  -v /host/codex-home:/home/quorum/.codex \
  quorum:local
```

or point `CODEX_HOME` at a path under `/data/quorum` so it persists with the
rest of the daemon's own state:

```sh
docker run --rm \
  -e QUORUM_REPO=owner/name \
  -e CODEX_HOME=/data/quorum/codex \
  -v /host/quorum-data:/data \
  quorum:local
```

Either way, populate that path with Codex's own config/auth files on the
host before the first run; the entrypoint does not create, seed, or rotate
them.

Startup readiness and the Docker `HEALTHCHECK` use the same probe (see
"Health probe" below). Web always binds loopback; the image declares no
`EXPOSE`, and publishing the port does not make it remotely reachable. Remote
access requires a separately secured proxy sharing the container's network
namespace (see "Reaching Web from a sidecar" below).

The daemon identity lock rejects another container serving the same repository
database, including containers whose isolated PID namespaces give both daemon
processes the same numeric PID. Stop the active container before replacement.

## Reaching Web from a sidecar

`quorum web` listens only on `127.0.0.1:$QUORUM_WEB_PORT` inside the container
and rejects non-loopback binds such as `--bind 0.0.0.0`. The only way to reach
it is to run a process in the same network namespace, where that loopback
address is shared:

```sh
docker run --rm --network container:<quorum-container> <helper-image> \
  <client> http://127.0.0.1:8080/
```

Kubernetes-style pods give the same result: containers in one pod share a
network namespace, so a sidecar there reaches Web on `127.0.0.1`.

The image publishes no port and declares no `EXPOSE`. Even with `-p`, Docker
forwards traffic to the container's bridge address, where nothing listens.
Peers on the same bridge network cannot connect to the Quorum container's IP on
the Web port either.

Quorum ships no proxy. Any component that relays Web beyond the shared
namespace is supplied and secured by the operator, runs outside Quorum, and is
outside the guarantees in this document.

`docker/network-verify.sh <image>` (run by `verify.sh`) checks this with real
containers. A `--network container:` helper gets an HTTP response from loopback
Web. A peer on the same user-defined bridge, a wrong port, and a stopped Web
all fail within bounded timeouts. `quorum web --bind 0.0.0.0` exits nonzero.
The image and container show no exposed or published ports.

## Health probe

`/usr/local/bin/quorum-health` (source `docker/health.sh`) is a read-only
POSIX-sh probe with two modes:

- **`liveness`** — the supervisor (`entrypoint.sh` under `tini`) and both
  required children, `quorum serve` and `quorum web`, are live (present and
  not zombies). The supervisor records its own PID, both child PIDs, and
  `QUORUM_REPO` in `/run/quorum/supervisor.pids` after starting both
  children; it deletes any earlier record before `quorum init` and removes
  the record on exit. A missing or malformed record is never live, and a
  `QUORUM_REPO` different from the recorded one fails.
- **`readiness`** (the default, run by `HEALTHCHECK`) — liveness, then each of
  these in order:
  1. `/data/quorum`, the repository checkout (with its `.git`), the worktree
     base, and the log directory exist and are readable, writable, and
     searchable by the runtime UID.
  2. The selected repository's database already exists, and one short-lived
     `quorum status --json` read of it exits 0. The probe checks the file
     first so it never creates a database for a wrong identity. That read
     opens and closes its own connection and holds no transaction between
     probes. A newer schema (`SchemaTooNew`), an unreadable database, or any
     other nonzero exit fails. The supervisor runs `quorum init` with the
     same binary before it writes the PID record, so the read finds a current
     schema and applies no migration. It never repairs lifecycle state or
     writes rows.
  3. The status reports the top-level daemon liveness as `Alive`. `None`
     (no authority) and `Stale` both fail.
  4. Web returns a real HTTP response on `127.0.0.1:$QUORUM_WEB_PORT`. The
     probe uses the pinned runtime `git` smart-HTTP client, which reports
     `repository ... not found` only after it receives a non-Git HTTP
     response. Neither process presence nor log lines count as a response.

Each invocation prints exactly one line and nothing on stderr:

| Output | Exit |
|---|---|
| `health: live` / `health: ready` | 0 |
| `health: not-live check=<name>` / `health: not-ready check=<name>` | 1 |
| `health: usage` (unknown mode or extra argument) | 2 |

`<name>` is one of `config` (invalid `QUORUM_REPO` or `QUORUM_WEB_PORT`),
`runtime`, `supervisor`, `serve`, `web`, `repo`, `paths`, `db`, `authority`,
or `http`. Raw status JSON and HTTP client output are never printed. Status
JSON is streamed through a filter that splits fields at commas and keeps a
64-byte prefix of each, so only two short counters reach the shell. The
HTTP diagnostic is captured up to 512 bytes and compared to one fixed string.

Bounds: one attempt per invocation, with no internal retries. The status
read has a 5s timeout and the HTTP request a 2s timeout. Each timeout sends
KILL 1s later, so a probe takes about 9s at worst. The probe reads at most 8
lines of the PID record. The image's
`HEALTHCHECK --interval=30s --timeout=15s --start-period=120s --retries=3`
runs `quorum-health readiness`. `docker exec <container> quorum-health
liveness` runs the other mode by hand. A replaced command, for example
`quorum --help`, reports unhealthy because it starts no supervisor. Pass
`--no-healthcheck` for such one-off runs if that matters.

## Lifecycle and overrides

An external SIGTERM reaches the full process group through `tini -g`. The
supervisor also records direct and descendant PIDs, sends TERM, waits a bounded
interval, escalates remaining processes to KILL, and reaps its direct children.
It never internally respawns them.

The container propagates `quorum serve`'s exact exit status, including 0, 3,
and 75. A Web-first failure stops serve and exits 1. Initialization failures
also propagate exactly. Set `QUORUM_SELF_UPDATE_DRAIN=1` to let serve request
external rebuild/relaunch with exit 75; it is disabled by default.

Docker command replacement is explicit and bypasses the default supervisor
command while retaining `tini`, for example:

```sh
docker run --rm quorum:local quorum --help
```

Runtime path and timing overrides are `QUORUM_REPO_DIR`,
`QUORUM_WORKTREE_BASE`, `QUORUM_LOG_DIR`, `QUORUM_WEB_PORT`,
`QUORUM_READY_TRIES`, and `QUORUM_SHUTDOWN_TRIES`; `QUORUM_RUN_DIR` and
`QUORUM_HEALTH_PROBE` relocate the PID record and probe for host-side
contract tests (`docker/entrypoint_test.sh`). The image contains no
credentials, tenancy, billing, gateway, or provisioning behavior; inject
provider and GitHub credentials at runtime.

## Container replacement

Exactly one container may serve a given repository identity's database at a
time; replacing the container that holds authority is the normal way to
redeploy, update environment or mount settings, or recover from a crash.
`docker/replace.sh`, `docker/replace-abrupt.sh`, and `docker/replace-negative.sh`
(run through `docker/verify.sh IMAGE`, or individually with
`docker/<script>.sh IMAGE`) are the verified suites behind every guarantee
below.

### Clean replacement

Stop and remove the running container, then start a replacement — the same
image for an ordinary redeploy, or a newer, verified release digest (see
"Deploy a published image by digest" above) for an upgrade — against the
same `QUORUM_REPO` and the same `/data` host mount. Always stop the old
container first: exactly one container may hold a repository's
`daemon_lock` at a time, and running two containers against one `/data` tree
at once is never a supported configuration.

```sh
docker stop quorum-prod && docker rm quorum-prod
docker pull ghcr.io/ag2trust/quorum@sha256:<new digest>   # upgrade only
docker run -d --name quorum-prod \
  -e QUORUM_REPO=owner/name \
  -v /host/quorum-data:/data \
  ghcr.io/ag2trust/quorum@sha256:<new digest>
```

`docker/replace.sh` seeds rows through a live container, stops and removes
it, applies an operator edit to the serve config through a one-off root
container against the stopped tree, then starts a second container over
the same tree and asserts: the repository, a fixed set of representative
rows seeded by the test (a specific task, a task note, all `pinned` rows,
all `control` rows, and the messages for one topic) plus the aggregate
counts in the status projection, the exact config bytes (including the
operator edit), recorded log bytes, and the worktree root are all
unchanged — there is no full-table or full-database diff anywhere in the
suite; the replacement serves from the same image and
`QUORUM_REPO`/mount shape; exactly one live daemon authority exists after
the restart; and Web in the second container reads the replacement
daemon's own database. This proves on-disk state survival and authority
handover only — it does not prove that an in-flight provider turn resumes.

### Abrupt replacement and stale daemon-lock takeover

A container can also disappear without a clean shutdown (host crash, `kill
-9`, OOM). `docker/replace-abrupt.sh` repeatedly `SIGKILL`s a live container
while a separate, continuously-running write load executes in the
background, and starts a replacement on the same tree once the daemon-lock
staleness window has elapsed, asserting each time that: every row
synchronously committed through the CLI before that background load started
survives — the background load's own rows are never asserted as committed
(the suite's own comment: they exist only to keep a WAL/SHM open so a kill
can land mid-transaction); the crash-image database (and its WAL, when the
kill lands mid-transaction) passes `PRAGMA integrity_check`; the replacement
takes over the stale `daemon_lock` row within a fixed bound (32s stale wait
+ startup, bounded at 75s total) without anything else editing that row
first; and every other recorded artifact, including the exact config
checksum, still matches the baseline. A replacement may reuse the stale
holder's exact numeric PID — this is expected inside a container's isolated
PID namespace and does not indicate a second live authority.

With a final replacement live, the suite also starts a bounded sequence of
real contender containers on the same tree, each in its own isolated PID
namespace, until one contender's `quorum serve` process happens to land on
the exact same numeric PID as the live holder's (CONTENDER_TRIES per
holder; if none match, the holder itself is killed and replaced for another
round, up to HOLDER_TRIES, after which the suite fails outright rather than
passing without ever observing a collision). Every contender in the
sequence — including the one that lands on the holder's PID — fails
authority acquisition (exit 2, logging that another daemon with that PID
already holds the DB), and the original holder remains the sole live
authority throughout, confirmed by its unchanged process start time and a
refreshed heartbeat. A passing run therefore did observe genuine equal-PID
contention and is accurate evidence that it is rejected on something other
than the raw PID.

Operationally: after an abrupt container death, start the replacement with
the same image, `QUORUM_REPO`, and mount once the stale window has passed;
`docker/replace-abrupt.sh` only ever starts the replacement after waiting
out that window, so it takes over the DB's existing `daemon_lock` row
within the bound above rather than needing any manual lock cleanup. Whether
a replacement started before the window elapses is refused is not covered
by this suite — that path is exercised only by a Rust unit test in
`quorum-core/src/daemon_lock.rs`, outside this doc's scope.

### Serve-config preservation

The entrypoint installs a per-repo serve config at
`/data/quorum/serve/<owner>__<name>.toml` only when no file exists at that
path yet; an existing file — including one hand-edited by an operator after
the first start — is never regenerated, reset, or overwritten by any later
start or replacement. `docker/replace.sh` verifies this directly: it appends
an operator edit to the effective config before replacing the container.
While the replacement container is live, it asserts only that the serve
process's `--config` argument still points at the same config path. The
full config byte-for-byte, including its checksum, is compared once — after
the replacement container is stopped — against the config recorded before
replacement, and the operator edit is asserted present in that recorded
config.

### One container per repository

Starting a second container against the same `/data` tree and `QUORUM_REPO`
while the first is live fails authority acquisition — see "Exactly one
container may serve a given repository identity's database at a time"
above — even when both containers' isolated PID namespaces happen to
assign their `quorum serve` processes the same numeric PID
(`docker/replace-abrupt.sh`, case (b) above). Always stop the existing
container before starting a replacement over the same tree and identity.

A different `QUORUM_REPO` value is a separate identity with its own
on-disk namespace under the same `/data` mount: `docker/replace-negative.sh`
starts a container with a second `owner/name` — while the original
identity's container is not running — against the same host tree, and
asserts it serves from its own namespace
(`/data/quorum/repos/<owner>__<name>/quorum.db` and
`/data/quorum/serve/<owner>__<name>.toml`), while the original identity's
DB and config stay byte-identical throughout and after. This proves
on-disk namespace isolation between identities, not the safety of running
both identities' containers at the same time; the suite never starts them
concurrently, so this doc makes no claim about that case.

### Fail-closed behavior

`docker/replace-negative.sh` breaks one precondition at a time and asserts
the container exits non-zero for the documented reason, leaves no container
serving the tree, and leaves the host tree byte-for-byte unchanged — no
`daemon_lock` row is taken and no fresh state is created over existing data:

- An unwritable mount — a read-only `/data`, or a writable `/data` with a
  read-only `/data/quorum` — fails closed with `unable to open database
  file` (exit 3).
- A tree owned by a different numeric UID/GID (not a read-only mount, but
  root-owned, which trips git's dubious-ownership safety check rather than
  a POSIX read-permission denial — Docker Desktop host bind mounts do not
  enforce owner/mode bits) is refused as foreign-owned with `is not a valid
  git checkout` (exit 1).
- A missing `/data/repos/project/.git` fails closed with its own distinct
  message naming that precondition: `is not a git checkout (.git is
  missing)` (exit 1).
- A corrupted repository `HEAD` fails closed with the *same* `is not a
  valid git checkout` message as the foreign-ownership case above (exit 1):
  the entrypoint reaches both through the identical `git rev-parse
  --is-inside-work-tree` check, so that message alone does not let an
  operator tell a corrupted checkout apart from a foreign-owned one;
  distinguishing the two requires inspecting tree ownership or `HEAD`
  directly, not the container's logged message.
- A corrupt SQLite header fails closed with its own distinct message,
  `file is not a database` (exit 3).
- A database with `PRAGMA user_version` above what the image's `quorum`
  binary supports is refused with exit 3 before any lock is taken or any
  persistent PRAGMA is applied — both through the entrypoint's `quorum init`
  and through `quorum serve` invoked directly.

After each negative case, restoring the broken precondition reproduces the
accepted tree byte-for-byte; starting a real container again to confirm it
resumes as the sole authority with every recorded artifact, DB row, and the
exact config checksum intact happens once, for the original identity, at
the end of the suite.

### Rollback limitations

Because deployment addresses images by digest (see "Deploy a published image
by digest" above), a rollback is just a clean replacement started from an
older release digest against the same `/data` tree — but there is no
supported downgrade path once that tree has been used by a newer schema. A
database already migrated to a newer `PRAGMA user_version` than an older
image's `quorum` binary supports
is refused outright (exit 3, logged as `db schema version N is newer than
this binary (M)`) rather than read or migrated backward; the refused
database is left byte-for-byte untouched. Rolling an image back after it has
run a newer binary against a `/data` tree therefore requires either keeping
the newer image, or discarding the state created under it so the older
image performs an ordinary fresh init — a direct corollary of that refusal
and of ordinary fresh-init behavior, not a separately tested guarantee —
since there is no in-place conversion back to an older schema.

### Scope of these guarantees

Every guarantee above, except the fresh-init-after-discard corollary in
"Rollback limitations" noted as such there, is backed by an assertion in
`replace.sh`, `replace-abrupt.sh`, or `replace-negative.sh`, not inferred.
These suites prove on-disk state survival, daemon-lock authority handover,
config preservation, and fail-closed behavior at the container and
filesystem level. They do not prove that an in-flight provider (agent) turn
in progress at the moment of replacement resumes — only that the durable
rows, worktree contents, and config bytes a resumed turn would depend on
survive intact.

## Publishing a release (maintainers)

`.github/workflows/container-publish.yml` builds the image once, tests it,
pushes it to `ghcr.io/ag2trust/quorum` by digest with no tag, and attests
SLSA provenance and an SPDX SBOM for that exact digest.
`.github/workflows/container-promote.yml` then verifies that digest from a
clean runner — anonymously first, to prove public availability, exactly as
"Deploy a published image by digest" above describes — before applying the
`sha-<revision>` and `<version>` tags and recording the digest in the
release notes. A verification failure skips promotion, so no release tag is
ever applied to an unverified digest.

Both are reusable `workflow_call` workflows with their own test suites.
`release.yml` calls them for every `v<version>` release tag, whether the tag
is pushed directly or created by `auto-tag.yml` on a push to `main`. It
resolves the tag to its commit, publishes the image after that, and promotes it
only once the native binary Release exists. The promote step then writes the
digest markers that "Deploy a published image by digest" reads.

### First publication: making the GHCR package public (one time, irreversible)

GHCR creates a new container package as **private** the first time any
workflow pushes to it, even though the source repository is public and even
though every later push reuses that same package. Until it is public,
`container-promote.yml`'s anonymous verification step will fail on every release until this is fixed, with
`docker/release-verify.sh` reporting that the pull "without credentials
failed ...; the GHCR package must be made public before release verification
can pass."

Fixing it is a one-time, two-part manual step — not something a workflow can
do for itself:

1. An organization owner allows package creation for the organization, so
   Actions is permitted to publish and later expose packages under it.
2. A package admin opens the `quorum` package's own settings (distinct from
   the repository's settings) and changes its visibility to **Public**.

GitHub treats that visibility change as irreversible: once a package is made
public, it cannot be made private again. Do this once, before the first
release this pipeline promotes; every later push to the same package keeps
the visibility a package admin already set.
