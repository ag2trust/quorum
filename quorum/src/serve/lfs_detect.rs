//! Large-file-storage (LFS) refusal before any daemon push.
//!
//! Daemon pushes run no hooks, so a push would publish LFS pointer files
//! without their objects. LFS is refused for now: publication detects LFS use
//! in the base or delivered tree and parks with `lfs-unsupported` instead of
//! pushing (technical spec, "Git LFS"). Detection reads no file content beyond
//! `.gitattributes` blobs and sub-1 KiB pointer candidates:
//!
//! - **`filter=lfs`.** `.gitattributes` blobs, found by path in `ls-tree -r`,
//!   are read; comment lines are skipped.
//! - **A pointer file.** `ls-tree -r -l` lists blob sizes; a blob under 1 KiB
//!   is a candidate, read through `cat-file --batch`, and counts when its first
//!   line is a spec v1 version header.
//!
//! The base tree's result is cached by tree SHA. For the delivered tree only
//! paths changed against the base (`diff-tree -r`) are examined. A listing
//! over its output bound fails closed with `detection bound exceeded`.
//!
//! One detector serves both workspace modes; only its git scope differs. In
//! linked mode git runs in the caller's repository ([`ensure_no_lfs`]). In
//! clone mode it runs on the private repository's hardened local profile
//! under its manager mutex ([`ensure_no_lfs_in_private_repo`]): `--git-dir`
//! only, no working directory in the repository, and no global or system
//! configuration, so no repository hook, filter, driver, or textconv runs.

use super::worktree::{git_non_checkout_command, run_git_with_limit};
use quorum_core::git::ObjectFormat;
use quorum_core::private_repo::PrivateRepo;
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

/// Park reason prefix for every LFS refusal, including a fail-closed bound.
pub(crate) const LFS_UNSUPPORTED: &str = "lfs-unsupported";
/// Detail of a fail-closed refusal: a listing exceeded its output bound.
pub(crate) const DETECTION_BOUND_EXCEEDED: &str = "detection bound exceeded";
/// Blobs strictly smaller than this are pointer candidates.
const POINTER_CANDIDATE_BYTES: u64 = 1024;
/// Spec v1 pointer version headers (current and legacy). These are data.
const POINTER_HEADERS: [&[u8]; 2] = [
    b"version https://git-lfs.github.com/spec/v1",
    b"version https://hawser.github.com/spec/v1",
];
/// Output bound for each `ls-tree`/`diff-tree` listing.
const LISTING_LIMIT: usize = 16 * 1024 * 1024;
/// Content budget of one `cat-file --batch` call. A single `.gitattributes`
/// over this budget fails closed.
const BATCH_BUDGET: usize = 512 * 1024;
/// Per-object allowance for the `cat-file --batch` header and trailer.
const BATCH_HEADER_BYTES: usize = 160;
const STDERR_LIMIT: u64 = 64 * 1024;
const GIT_TIMEOUT: Duration = Duration::from_secs(60);
/// Cached base-tree results; the cache is cleared when it fills.
const BASE_CACHE_LIMIT: usize = 256;
/// Bound on a path quoted in a park detail.
const DETAIL_PATH_CHARS: usize = 200;

#[cfg(test)]
thread_local! {
    /// Test-only: `(git binary, listing bound)` for detection run on this
    /// thread, so a test can count `cat-file` calls or force the bound.
    pub(super) static TEST_OVERRIDE: std::cell::RefCell<Option<(PathBuf, usize)>> =
        const { std::cell::RefCell::new(None) };
}

/// True when a publication error is an LFS refusal, so the park site records
/// it as the reason instead of framing it as a generic publication failure.
pub(crate) fn is_lfs_unsupported(error: &str) -> bool {
    error.starts_with(LFS_UNSUPPORTED)
}

/// Refuse a publication of `source_sha` whose base (`base_ref`) or delivered
/// tree uses LFS. `Err` starting with [`LFS_UNSUPPORTED`] is a refusal; any
/// other `Err` is a detection failure. Either way nothing may be pushed.
/// `scope` is the git argument prefix selecting the repository; the caller
/// chooses it at an audited call site.
pub(crate) async fn ensure_no_lfs(
    scope: &[OsString],
    format: ObjectFormat,
    base_ref: &str,
    source_sha: &str,
) -> Result<(), String> {
    let scope = Scope::Linked {
        git_bin: PathBuf::from("git"),
        format,
        prefix: scope.to_vec(),
    };
    Detector::new(scope).refuse(base_ref, source_sha).await
}

/// [`ensure_no_lfs`] in clone mode: the same detection, run on the private
/// repository `repo` through its hardened local profile, each command under
/// its manager mutex. `base_ref` and `source_sha` name objects in `repo`.
/// Each git command blocks the calling thread, as other private-repository
/// operations do.
#[allow(dead_code)] // no clone-mode publication caller yet
pub(crate) async fn ensure_no_lfs_in_private_repo(
    repo: &PrivateRepo,
    base_ref: &str,
    source_sha: &str,
) -> Result<(), String> {
    Detector::new(Scope::Private(repo))
        .refuse(base_ref, source_sha)
        .await
}

enum Stop {
    /// LFS use found, or a bound exceeded: refuse.
    Lfs(String),
    /// Detection could not complete.
    Failed(String),
}

/// `Some(detail)` for an LFS base tree, `None` for a clean one.
fn base_cache() -> &'static Mutex<HashMap<String, Option<String>>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Option<String>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

struct Candidate {
    path: Vec<u8>,
    oid: String,
    size: usize,
    attributes: bool,
    pointer: bool,
}

/// Where detection runs git.
enum Scope<'a> {
    /// Linked mode: [`git_non_checkout_command`] with the caller's argument
    /// prefix selecting the repository.
    Linked {
        git_bin: PathBuf,
        format: ObjectFormat,
        prefix: Vec<OsString>,
    },
    /// Clone mode: the private repository's hardened local profile.
    Private(&'a PrivateRepo),
}

struct Detector<'a> {
    scope: Scope<'a>,
    listing_limit: usize,
}

impl<'a> Detector<'a> {
    #[allow(unused_mut)]
    fn new(mut scope: Scope<'a>) -> Self {
        let mut listing_limit = LISTING_LIMIT;
        #[cfg(test)]
        if let Some((test_git, limit)) = TEST_OVERRIDE.with(|o| o.borrow().clone()) {
            // The private scope's git binary is the hardened profile's own.
            if let Scope::Linked { git_bin, .. } = &mut scope {
                *git_bin = test_git;
            }
            listing_limit = limit;
        }
        Self {
            scope,
            listing_limit,
        }
    }

    /// [`Detector::check`], with a stop rendered as the caller's error.
    async fn refuse(&self, base_ref: &str, source_sha: &str) -> Result<(), String> {
        self.check(base_ref, source_sha)
            .await
            .map_err(|stop| match stop {
                Stop::Lfs(detail) => format!("{LFS_UNSUPPORTED}: {detail}"),
                Stop::Failed(error) => format!("LFS detection failed: {error}"),
            })
    }

    /// A linked-scope command: the repository prefix, nothing else yet.
    fn linked_command(git_bin: &Path, format: ObjectFormat, prefix: &[OsString]) -> Command {
        let mut command = Command::from(git_non_checkout_command(git_bin, format));
        command.args(prefix).stdin(Stdio::null());
        command
    }

    /// Run `git <sub> <options> --end-of-options <data>` in the scope, each
    /// output pipe bounded to `limit` bytes. A non-zero exit is returned in
    /// the output; an `Err` containing `-byte limit` is an overflow.
    async fn run(
        &self,
        sub: &'static str,
        options: &[&str],
        data: &[&str],
        limit: usize,
        label: &str,
    ) -> Result<Output, String> {
        match &self.scope {
            Scope::Linked {
                git_bin,
                format,
                prefix,
            } => {
                let mut command = Self::linked_command(git_bin, *format, prefix);
                command
                    .arg(sub)
                    .args(options)
                    .arg("--end-of-options")
                    .args(data);
                run_git_with_limit(command, GIT_TIMEOUT, limit, label).await
            }
            Scope::Private(repo) => repo
                .read_objects(sub, options, data, None, limit, GIT_TIMEOUT)
                .map_err(|error| format!("{label}: {error}")),
        }
    }

    async fn check(&self, base_ref: &str, source_sha: &str) -> Result<(), Stop> {
        let base_tree = self.tree(base_ref).await?;
        let delivered_tree = self.tree(source_sha).await?;
        self.check_base(&base_tree).await?;
        if base_tree == delivered_tree {
            return Ok(());
        }
        let changed = self.changed_paths(&base_tree, &delivered_tree).await?;
        if changed.is_empty() {
            return Ok(());
        }
        self.scan(&delivered_tree, Some(&changed)).await
    }

    async fn check_base(&self, tree: &str) -> Result<(), Stop> {
        let cached = base_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(tree)
            .cloned();
        let result = match cached {
            Some(result) => result,
            None => {
                let result = match self.scan(tree, None).await {
                    Ok(()) => None,
                    Err(Stop::Lfs(detail)) if detail != DETECTION_BOUND_EXCEEDED => Some(detail),
                    // A bound or a failure is not a property of the tree.
                    Err(stop) => return Err(stop),
                };
                let mut cache = base_cache()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if cache.len() >= BASE_CACHE_LIMIT {
                    cache.clear();
                }
                cache.insert(tree.to_string(), result.clone());
                result
            }
        };
        match result {
            Some(detail) => Err(Stop::Lfs(detail)),
            None => Ok(()),
        }
    }

    async fn tree(&self, rev: &str) -> Result<String, Stop> {
        let output = self
            .run(
                "rev-parse",
                &["--verify", "--quiet"],
                &[&format!("{rev}^{{tree}}")],
                4096,
                "git rev-parse tree",
            )
            .await
            .map_err(Stop::Failed)?;
        let tree = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !output.status.success() || tree.is_empty() {
            return Err(Stop::Failed(format!("cannot resolve the tree of {rev}")));
        }
        Ok(tree)
    }

    /// One bounded listing. Exceeding the bound fails closed as LFS use.
    async fn listing(
        &self,
        sub: &'static str,
        options: &[&str],
        data: &[&str],
        label: &str,
    ) -> Result<Vec<u8>, Stop> {
        match self
            .run(sub, options, data, self.listing_limit, label)
            .await
        {
            Ok(output) if output.status.success() => Ok(output.stdout),
            Ok(output) => Err(Stop::Failed(format!(
                "{label} failed: {}",
                bounded(&String::from_utf8_lossy(&output.stderr))
            ))),
            Err(error) if error.contains("-byte limit") => {
                Err(Stop::Lfs(DETECTION_BOUND_EXCEEDED.to_string()))
            }
            Err(error) => Err(Stop::Failed(error)),
        }
    }

    /// Paths whose delivered-side entry is a blob that differs from the base.
    async fn changed_paths(&self, base: &str, delivered: &str) -> Result<HashSet<Vec<u8>>, Stop> {
        let raw = self
            .listing(
                "diff-tree",
                &["-r", "-z", "--no-renames"],
                &[base, delivered],
                "git diff-tree",
            )
            .await?;
        let mut changed = HashSet::new();
        let mut fields = raw.split(|b| *b == 0);
        while let Some(meta) = fields.next() {
            if meta.is_empty() {
                continue;
            }
            let path = fields
                .next()
                .ok_or_else(|| Stop::Failed("git diff-tree: truncated entry".into()))?;
            let meta = String::from_utf8_lossy(meta);
            let parts: Vec<&str> = meta.trim_start_matches(':').split(' ').collect();
            let [_, dst_mode, _, _, status] = parts[..] else {
                return Err(Stop::Failed(format!(
                    "git diff-tree: unexpected entry {meta:?}"
                )));
            };
            if status.starts_with('D') || dst_mode == "160000" {
                continue;
            }
            changed.insert(path.to_vec());
        }
        Ok(changed)
    }

    /// Examine `tree`, restricted to `only` when given.
    async fn scan(&self, tree: &str, only: Option<&HashSet<Vec<u8>>>) -> Result<(), Stop> {
        let listing = self
            .listing(
                "ls-tree",
                &["-r", "-l", "-z", "--full-tree"],
                &[tree],
                "git ls-tree",
            )
            .await?;
        let mut candidates = Vec::new();
        for entry in listing.split(|b| *b == 0).filter(|e| !e.is_empty()) {
            let Some(tab) = entry.iter().position(|b| *b == b'\t') else {
                return Err(Stop::Failed("git ls-tree: entry without a path".into()));
            };
            let (meta, path) = (&entry[..tab], &entry[tab + 1..]);
            if only.is_some_and(|only| !only.contains(path)) {
                continue;
            }
            let meta = String::from_utf8_lossy(meta);
            let fields: Vec<&str> = meta.split_whitespace().collect();
            let [_, kind, oid, size] = fields[..] else {
                return Err(Stop::Failed(format!(
                    "git ls-tree: unexpected entry {meta:?}"
                )));
            };
            if kind != "blob" {
                continue;
            }
            let size: u64 = size
                .parse()
                .map_err(|_| Stop::Failed(format!("git ls-tree: bad size {meta:?}")))?;
            let name = path.rsplit(|b| *b == b'/').next().unwrap_or(path);
            let attributes = name == b".gitattributes";
            let pointer = size < POINTER_CANDIDATE_BYTES;
            if !attributes && !pointer {
                continue;
            }
            if size > BATCH_BUDGET as u64 {
                return Err(Stop::Lfs(DETECTION_BOUND_EXCEEDED.to_string()));
            }
            candidates.push(Candidate {
                path: path.to_vec(),
                oid: oid.to_string(),
                size: size as usize,
                attributes,
                pointer,
            });
        }

        let mut start = 0;
        while start < candidates.len() {
            let mut end = start;
            let mut budget = 0;
            while let Some(candidate) = candidates.get(end) {
                let cost = candidate.size + BATCH_HEADER_BYTES;
                if end > start && budget + cost > BATCH_BUDGET {
                    break;
                }
                budget += cost;
                end += 1;
            }
            let batch = &candidates[start..end];
            let contents = self.read_blobs(batch, budget).await?;
            for candidate in batch {
                let content = contents.get(&candidate.oid).ok_or_else(|| {
                    Stop::Failed(format!("git cat-file --batch: missing {}", candidate.oid))
                })?;
                if candidate.pointer && is_pointer(content) {
                    return Err(Stop::Lfs(format!(
                        "pointer file {}",
                        quoted_path(&candidate.path)
                    )));
                }
                if candidate.attributes && has_lfs_filter(content) {
                    return Err(Stop::Lfs(format!(
                        "filter=lfs in {}",
                        quoted_path(&candidate.path)
                    )));
                }
            }
            start = end;
        }
        Ok(())
    }

    /// Read `batch` through one `cat-file --batch`, its output bounded to
    /// `limit` bytes. The bound already covers every requested object.
    async fn read_blobs(
        &self,
        batch: &[Candidate],
        limit: usize,
    ) -> Result<HashMap<String, Vec<u8>>, Stop> {
        let mut input = Vec::new();
        for candidate in batch {
            input.extend_from_slice(candidate.oid.as_bytes());
            input.push(b'\n');
        }
        let label = "git cat-file --batch";
        let out = match &self.scope {
            Scope::Linked {
                git_bin,
                format,
                prefix,
            } => {
                let command = Self::linked_command(git_bin, *format, prefix);
                Self::linked_batch(command, input, limit).await?
            }
            Scope::Private(repo) => {
                let output = match repo.read_objects(
                    "cat-file",
                    &["--batch"],
                    &[],
                    Some(input),
                    limit,
                    GIT_TIMEOUT,
                ) {
                    Ok(output) => output,
                    Err(error) if error.to_string().contains("-byte limit") => {
                        return Err(Stop::Lfs(DETECTION_BOUND_EXCEEDED.to_string()));
                    }
                    Err(error) => return Err(Stop::Failed(format!("{label}: {error}"))),
                };
                if !output.status.success() {
                    return Err(Stop::Failed(format!(
                        "{label} failed: {}",
                        bounded(&String::from_utf8_lossy(&output.stderr))
                    )));
                }
                output.stdout
            }
        };
        parse_batch(&out).map_err(|error| Stop::Failed(format!("{label}: {error}")))
    }

    /// The linked scope's `cat-file --batch` on `command`, streaming `input`
    /// and reading at most `limit` bytes of output.
    async fn linked_batch(
        mut command: Command,
        input: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<u8>, Stop> {
        command
            .args(["cat-file", "--batch"])
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_OPTIONAL_LOCKS", "0")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let label = "git cat-file --batch";
        let mut child = command
            .spawn()
            .map_err(|error| Stop::Failed(format!("{label}: {error}")))?;
        let (Some(mut stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            let _ = child.kill().await;
            return Err(Stop::Failed(format!("{label}: pipes unavailable")));
        };
        let write = async move {
            // A child that exits early closes the pipe; its status reports why.
            let _ = stdin.write_all(&input).await;
        };
        let read_out = async move {
            let mut bytes = Vec::new();
            stdout
                .take(limit as u64 + 1)
                .read_to_end(&mut bytes)
                .await
                .map(|_| bytes)
        };
        let read_err = async move {
            let mut bytes = Vec::new();
            let _ = stderr.take(STDERR_LIMIT).read_to_end(&mut bytes).await;
            bytes
        };
        let joined = tokio::time::timeout(GIT_TIMEOUT, async {
            let ((), out, err) = tokio::join!(write, read_out, read_err);
            (out, err)
        })
        .await;
        let (out, err) = match joined {
            Ok(joined) => joined,
            Err(_) => {
                let _ = child.kill().await;
                return Err(Stop::Failed(format!(
                    "{label}: timed out after {}s",
                    GIT_TIMEOUT.as_secs()
                )));
            }
        };
        let out = match out {
            Ok(out) if out.len() <= limit => out,
            Ok(_) => {
                let _ = child.kill().await;
                return Err(Stop::Lfs(DETECTION_BOUND_EXCEEDED.to_string()));
            }
            Err(error) => {
                let _ = child.kill().await;
                return Err(Stop::Failed(format!("{label}: stdout: {error}")));
            }
        };
        let status = match tokio::time::timeout(GIT_TIMEOUT, child.wait()).await {
            Ok(status) => status.map_err(|error| Stop::Failed(format!("{label}: {error}")))?,
            Err(_) => {
                let _ = child.kill().await;
                return Err(Stop::Failed(format!("{label}: wait timed out")));
            }
        };
        if !status.success() {
            return Err(Stop::Failed(format!(
                "{label} failed: {}",
                bounded(&String::from_utf8_lossy(&err))
            )));
        }
        Ok(out)
    }
}

fn parse_batch(mut rest: &[u8]) -> Result<HashMap<String, Vec<u8>>, String> {
    let mut contents = HashMap::new();
    while !rest.is_empty() {
        let newline = rest
            .iter()
            .position(|b| *b == b'\n')
            .ok_or("truncated header")?;
        let header = String::from_utf8_lossy(&rest[..newline]).into_owned();
        let fields: Vec<&str> = header.split(' ').collect();
        let [oid, "blob", size] = fields[..] else {
            return Err(format!("unexpected header {header:?}"));
        };
        let size: usize = size.parse().map_err(|_| format!("bad size {header:?}"))?;
        let body = newline + 1;
        if rest.len() < body + size + 1 {
            return Err("truncated body".into());
        }
        contents.insert(oid.to_string(), rest[body..body + size].to_vec());
        rest = &rest[body + size + 1..];
    }
    Ok(contents)
}

/// The first line, and only the first line, is a pointer version header.
fn is_pointer(content: &[u8]) -> bool {
    let line = content.split(|b| *b == b'\n').next().unwrap_or_default();
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    POINTER_HEADERS.contains(&line)
}

/// A non-comment attribute line assigns `filter=lfs`.
fn has_lfs_filter(content: &[u8]) -> bool {
    String::from_utf8_lossy(content).lines().any(|line| {
        let line = line.trim_start();
        !line.starts_with('#')
            && line
                .split_whitespace()
                .skip(1)
                .any(|attribute| attribute == "filter=lfs")
    })
}

fn quoted_path(path: &[u8]) -> String {
    let path: String = String::from_utf8_lossy(path)
        .chars()
        .take(DETAIL_PATH_CHARS)
        .collect();
    format!("{path:?}")
}

fn bounded(text: &str) -> String {
    text.trim().chars().take(DETAIL_PATH_CHARS * 2).collect()
}

#[cfg(unix)]
#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::process::Command as StdCommand;

    const HEADER: &str = "version https://git-lfs.github.com/spec/v1";
    const LEGACY: &str = "version https://hawser.github.com/spec/v1";

    struct Repo {
        dir: tempfile::TempDir,
    }

    impl Repo {
        /// A repository whose `main` holds `base` plus a unique marker, so
        /// its base tree is never shared with another test through the cache.
        fn new(base: &[(&str, &[u8])]) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let repo = Self { dir };
            repo.git(&["init", "-q", "-b", "main"]);
            let marker = repo.dir.path().display().to_string();
            repo.write("marker.txt", marker.as_bytes());
            for (path, content) in base {
                repo.write(path, content);
            }
            repo.commit("base");
            repo
        }

        fn path(&self) -> &Path {
            self.dir.path()
        }

        fn git(&self, args: &[&str]) -> String {
            let output = StdCommand::new("git")
                .arg("-C")
                .arg(self.path())
                .args(args)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn write(&self, path: &str, content: &[u8]) {
            let full = self.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, content).unwrap();
        }

        fn commit(&self, message: &str) -> String {
            self.git(&["add", "-A"]);
            self.git(&["commit", "-q", "--allow-empty", "-m", message]);
            self.git(&["rev-parse", "HEAD"])
        }

        /// Commit `files` on top of `main` (on a side branch) and return it.
        fn deliver(&self, files: &[(&str, &[u8])]) -> String {
            self.git(&["checkout", "-q", "-B", "work", "main"]);
            for (path, content) in files {
                self.write(path, content);
            }
            self.commit("deliver")
        }

        async fn check(&self, source: &str) -> Result<(), String> {
            let scope = [OsString::from("-C"), self.path().as_os_str().to_owned()];
            ensure_no_lfs(&scope, ObjectFormat::Sha1, "main", source).await
        }
    }

    fn pointer(header: &str) -> Vec<u8> {
        format!("{header}\noid sha256:{}\nsize 12345\n", "a".repeat(64)).into_bytes()
    }

    fn assert_refused(result: Result<(), String>, detail: &str) {
        let error = result.expect_err("LFS use must be refused");
        assert!(is_lfs_unsupported(&error), "{error}");
        assert!(error.contains(detail), "{error} must name {detail}");
    }

    /// A wrapper git that logs each argv and each `cat-file --batch` stdin.
    fn logging_git(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let script = dir.join("git-logger");
        let argv = dir.join("argv.log");
        let stdin = dir.join("stdin.log");
        crate::test_exec::write_executable(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{argv}'\n\
                 case \"$*\" in *'cat-file --batch'*) tee -a '{stdin}' | git \"$@\";; \
                 *) exec git \"$@\";; esac\n",
                argv = argv.display(),
                stdin = stdin.display()
            ),
        );
        (script, argv, stdin)
    }

    fn batch_calls(argv: &Path) -> usize {
        std::fs::read_to_string(argv)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.contains("cat-file --batch"))
            .count()
    }

    struct Override;
    impl Override {
        fn set(git: PathBuf, limit: usize) -> Self {
            TEST_OVERRIDE.with(|o| *o.borrow_mut() = Some((git, limit)));
            Override
        }
    }
    impl Drop for Override {
        fn drop(&mut self) {
            TEST_OVERRIDE.with(|o| *o.borrow_mut() = None);
        }
    }

    #[tokio::test]
    async fn filter_lfs_in_base_attributes_is_refused() {
        let repo = Repo::new(&[(
            "assets/.gitattributes",
            b"# tracked\n*.bin filter=lfs diff=lfs merge=lfs -text\n",
        )]);
        let source = repo.deliver(&[("src.txt", b"code\n")]);
        assert_refused(
            repo.check(&source).await,
            "filter=lfs in \"assets/.gitattributes\"",
        );
    }

    #[tokio::test]
    async fn filter_lfs_added_by_delivery_is_refused() {
        let repo = Repo::new(&[]);
        let source = repo.deliver(&[(".gitattributes", b"*.psd filter=lfs\n")]);
        assert_refused(repo.check(&source).await, "filter=lfs");
    }

    #[tokio::test]
    async fn pointer_without_attribute_is_refused() {
        let repo = Repo::new(&[]);
        let source = repo.deliver(&[("data/model.bin", &pointer(HEADER))]);
        assert_refused(repo.check(&source).await, "pointer file \"data/model.bin\"");
    }

    #[tokio::test]
    async fn legacy_hawser_pointer_is_refused() {
        let repo = Repo::new(&[]);
        let source = repo.deliver(&[("old.bin", &pointer(LEGACY))]);
        assert_refused(repo.check(&source).await, "pointer file \"old.bin\"");
    }

    #[tokio::test]
    async fn listing_over_bound_fails_closed() {
        let repo = Repo::new(&[]);
        let source = repo.deliver(&[("a.txt", b"plain\n")]);
        let _override = Override::set(PathBuf::from("git"), 16);
        let error = repo.check(&source).await.unwrap_err();
        assert_eq!(
            error,
            format!("{LFS_UNSUPPORTED}: {DETECTION_BOUND_EXCEEDED}")
        );
    }

    #[tokio::test]
    async fn non_lfs_shapes_are_not_refused() {
        let quoted = format!("# Notes\n\nThe pointer header is:\n{HEADER}\n");
        let mut large = pointer(HEADER);
        large.resize(POINTER_CANDIDATE_BYTES as usize, b'x');
        let repo = Repo::new(&[(".gitattributes", b"# *.bin filter=lfs\n*.txt text\n")]);
        let source = repo.deliver(&[
            ("docs/quoted.md", quoted.as_bytes()),
            ("big.bin", &large),
            ("sub/.gitattributes", b"  #*.dat filter=lfs\n*.dat -text\n"),
        ]);
        repo.check(&source)
            .await
            .expect("quoted header, a 1 KiB file, and commented filter=lfs are not LFS");
        // Sanity: one byte smaller, the same file is a candidate and refused.
        large.truncate(POINTER_CANDIDATE_BYTES as usize - 1);
        let source = repo.deliver(&[("big.bin", &large)]);
        assert_refused(repo.check(&source).await, "pointer file \"big.bin\"");
    }

    #[tokio::test]
    async fn unchanged_base_is_not_rescanned_and_reads_only_candidates() {
        let scratch = tempfile::tempdir().unwrap();
        let (git, argv, stdin) = logging_git(scratch.path());
        let _override = Override::set(git, LISTING_LIMIT);
        let big = vec![b'z'; 4096];
        let repo = Repo::new(&[("base-small.txt", b"small\n"), ("base-big.bin", &big)]);
        let first = repo.deliver(&[("one.txt", b"one\n"), ("one-big.bin", &[b'y'; 2048])]);
        repo.check(&first).await.unwrap();
        let first_calls = batch_calls(&argv);
        assert_eq!(
            first_calls, 2,
            "base scan and delivered scan each read once"
        );

        let base_small = repo.git(&["rev-parse", "main:base-small.txt"]);
        let base_big = repo.git(&["rev-parse", "main:base-big.bin"]);
        let one_big = repo.git(&["rev-parse", "work:one-big.bin"]);
        let read = std::fs::read_to_string(&stdin).unwrap();
        assert!(
            read.contains(&base_small),
            "sub-1 KiB base blob is a candidate"
        );
        assert!(
            !read.contains(&base_big),
            "a 1 KiB+ base blob is never read"
        );
        assert!(
            !read.contains(&one_big),
            "a 1 KiB+ delivered blob is never read"
        );

        // Same base, a delivery with no candidates: no cat-file at all.
        let second = repo.deliver(&[("two-big.bin", &[b'w'; 2048])]);
        std::fs::remove_file(&stdin).ok();
        repo.check(&second).await.unwrap();
        assert_eq!(
            batch_calls(&argv),
            first_calls,
            "the cached base tree must not be rescanned"
        );
        assert!(!stdin.exists(), "no blob content may be read");

        // Same base, a delivery with a candidate: only the delivered blob.
        let third = repo.deliver(&[("three.txt", b"three\n")]);
        repo.check(&third).await.unwrap();
        assert_eq!(batch_calls(&argv), first_calls + 1);
        let read = std::fs::read_to_string(&stdin).unwrap();
        assert!(!read.contains(&base_small), "base blobs are not re-read");
        assert!(read.contains(&repo.git(&["rev-parse", "work:three.txt"])));
    }

    /// Clone mode: a real private repository on the hardened profile, its
    /// daemon `HOME` holding the shared fixture's hostile operator config.
    struct Private {
        _root: tempfile::TempDir,
        tripwire: crate::serve::hostile_git::Tripwire,
        repo: PrivateRepo,
        work: PathBuf,
    }

    impl Private {
        /// `main` holds `base` plus a unique marker (see [`Repo::new`]).
        fn new(base: &[(&str, &[u8])]) -> Self {
            use crate::serve::hostile_git::{git, plant_operator, real_git, Tripwire};
            use quorum_core::git::{HardenedGit, WorkspaceMode};
            let root = tempfile::tempdir().unwrap();
            let tripwire = Tripwire::new(root.path());
            let state = root.path().join("state");
            let home = root.path().join("home");
            std::fs::create_dir_all(&state).unwrap();
            plant_operator(&home, &tripwire, "https://example.invalid/r.git", &[]);
            let env: Vec<(OsString, OsString)> = vec![
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("HOME".into(), home.into()),
            ];
            let hardened =
                HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env)
                    .unwrap();
            let repo =
                PrivateRepo::create(&hardened, state.join("repository.git"), ObjectFormat::Sha1)
                    .unwrap();
            let work = root.path().join("work");
            std::fs::create_dir_all(&work).unwrap();
            git(&work, &["init", "-q", "-b", "main"]);
            let private = Private {
                _root: root,
                tripwire,
                repo,
                work,
            };
            let marker = private.work.display().to_string();
            private.commit(&[("marker.txt", marker.as_bytes())]);
            private.commit(base);
            private
        }

        /// Commit `files` on the current branch and copy every branch into
        /// the private repository.
        fn commit(&self, files: &[(&str, &[u8])]) -> String {
            use crate::serve::hostile_git::git;
            for (path, content) in files {
                let full = self.work.join(path);
                std::fs::create_dir_all(full.parent().unwrap()).unwrap();
                std::fs::write(full, content).unwrap();
            }
            git(&self.work, &["add", "-A"]);
            git(
                &self.work,
                &["commit", "-q", "--allow-empty", "-m", "commit"],
            );
            let work = self.work.to_str().unwrap();
            git(
                self.repo.path(),
                &["fetch", "-q", work, "+refs/heads/*:refs/heads/*"],
            );
            git(&self.work, &["rev-parse", "HEAD"])
        }

        /// Commit `files` on top of `main` (on a side branch) and return it.
        fn deliver(&self, files: &[(&str, &[u8])]) -> String {
            crate::serve::hostile_git::git(&self.work, &["checkout", "-q", "-B", "work", "main"]);
            self.commit(files)
        }

        async fn check(&self, source: &str) -> Result<(), String> {
            ensure_no_lfs_in_private_repo(&self.repo, "refs/heads/main", source).await
        }
    }

    #[tokio::test]
    async fn private_repo_refuses_an_lfs_base() {
        let private = Private::new(&[(
            "assets/.gitattributes",
            b"*.bin filter=lfs diff=lfs merge=lfs -text\n",
        )]);
        let source = private.deliver(&[("src.txt", b"code\n")]);
        assert_refused(
            private.check(&source).await,
            "filter=lfs in \"assets/.gitattributes\"",
        );
        private.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn private_repo_refuses_a_delivered_pointer_without_attribute() {
        let private = Private::new(&[("docs/readme.md", b"plain\n")]);
        let source = private.deliver(&[("data/model.bin", &pointer(HEADER))]);
        assert_refused(
            private.check(&source).await,
            "pointer file \"data/model.bin\"",
        );
        let source = private.deliver(&[("old.bin", &pointer(LEGACY))]);
        assert_refused(private.check(&source).await, "pointer file \"old.bin\"");
        private.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn private_repo_passes_a_clean_tree() {
        let quoted = format!("The pointer header is:\n{HEADER}\n");
        let private = Private::new(&[(".gitattributes", b"# *.bin filter=lfs\n*.txt text\n")]);
        let source = private.deliver(&[
            ("docs/quoted.md", quoted.as_bytes()),
            ("big.bin", &[b'x'; 4096]),
            ("src/main.rs", b"fn main() {}\n"),
        ]);
        private
            .check(&source)
            .await
            .expect("a clean private-repository tree passes");
        private.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn private_repo_listing_over_bound_fails_closed() {
        let private = Private::new(&[]);
        let source = private.deliver(&[("a.txt", b"plain\n")]);
        let _override = Override::set(PathBuf::from("git"), 16);
        assert_eq!(
            private.check(&source).await.unwrap_err(),
            format!("{LFS_UNSUPPORTED}: {DETECTION_BOUND_EXCEEDED}")
        );
        private.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn private_repo_unresolvable_ref_is_a_failure_not_a_refusal() {
        let private = Private::new(&[]);
        let error = ensure_no_lfs_in_private_repo(&private.repo, "refs/heads/absent", "main")
            .await
            .unwrap_err();
        assert!(!is_lfs_unsupported(&error), "{error}");
        assert!(error.starts_with("LFS detection failed"), "{error}");
        let refused = private.repo.read_objects(
            "update-ref",
            &[],
            &["refs/heads/x", "HEAD"],
            None,
            4096,
            GIT_TIMEOUT,
        );
        assert!(refused.is_err(), "only object reads are admitted");
        private.tripwire.assert_empty();
    }

    #[test]
    fn attribute_and_pointer_rules() {
        assert!(has_lfs_filter(b"*.bin filter=lfs\n"));
        assert!(has_lfs_filter(b"[attr]big filter=lfs diff=lfs\n"));
        assert!(!has_lfs_filter(b"# *.bin filter=lfs\n"));
        assert!(!has_lfs_filter(b"*.bin filter=lfsx\n"));
        assert!(
            !has_lfs_filter(b"filter=lfs\n"),
            "a pattern alone assigns nothing"
        );
        assert!(is_pointer(HEADER.as_bytes()));
        assert!(is_pointer(&pointer(LEGACY)));
        assert!(!is_pointer(format!("x\n{HEADER}\n").as_bytes()));
        assert!(!is_pointer(format!("{HEADER}2\n").as_bytes()));
    }
}
