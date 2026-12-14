//! `remote_url` validation and derivation for the private repository.
//!
//! Validation enforces the technical spec's accept list: `https://`,
//! `ssh://`, scp-like `[user@]host:path`, and `file://`. Transport-helper
//! syntax (`<name>::`), an option-looking leading `-`, control characters
//! (including CR and LF), embedded credentials, and the empty string are
//! rejected with [`QuorumError::Usage`] (exit 2).
//!
//! Derivation reads exactly one file, `<repo_dir>/.git/config`, with the
//! pure-Rust parser below. No git process runs, so `include.path`,
//! `includeIf.*.path`, and every other repository or global config file are
//! never consulted. A `.git` that is not a real directory (a gitfile, as in a
//! linked worktree or submodule, or a symlink) is refused: the operator must
//! set `remote_url` explicitly.

use std::io::Read;
use std::path::Path;

use crate::error::{QuorumError, Result};

/// Largest `.git/config` derivation reads before refusing.
pub const CONFIG_READ_LIMIT: u64 = 1024 * 1024;

/// The accepted URL forms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteScheme {
    Https,
    Ssh,
    /// `[user@]host:path`; git speaks ssh to it.
    ScpLike,
    File,
}

impl RemoteScheme {
    /// The git protocol name used for `protocol.<name>.allow` and
    /// `GIT_ALLOW_PROTOCOL`.
    pub fn protocol(self) -> &'static str {
        match self {
            RemoteScheme::Https => "https",
            RemoteScheme::Ssh | RemoteScheme::ScpLike => "ssh",
            RemoteScheme::File => "file",
        }
    }
}

/// A `remote_url` that passed [`validate_remote_url`]. The text is kept
/// byte-for-byte as given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteUrl {
    url: String,
    scheme: RemoteScheme,
}

impl RemoteUrl {
    pub fn as_str(&self) -> &str {
        &self.url
    }

    pub fn scheme(&self) -> RemoteScheme {
        self.scheme
    }
}

fn reject(msg: impl std::fmt::Display) -> QuorumError {
    QuorumError::Usage(format!("remote_url: {msg}"))
}

/// Validate `url` against the accept list. Every rejection is
/// [`QuorumError::Usage`] (exit 2).
pub fn validate_remote_url(url: &str) -> Result<RemoteUrl> {
    if url.is_empty() {
        return Err(reject("must not be empty"));
    }
    if url.chars().any(char::is_control) {
        return Err(reject(
            "must not contain control characters (CR, LF, or others)",
        ));
    }
    if url.starts_with('-') {
        return Err(reject("must not begin with '-'"));
    }
    if is_transport_helper(url) {
        return Err(reject("transport-helper syntax '<name>::' is not allowed"));
    }

    let scheme = if let Some(rest) = url.strip_prefix("https://") {
        check_authority_url(rest, false)?;
        RemoteScheme::Https
    } else if let Some(rest) = url.strip_prefix("ssh://") {
        check_authority_url(rest, true)?;
        RemoteScheme::Ssh
    } else if let Some(rest) = url.strip_prefix("file://") {
        if !rest.starts_with('/') || rest.len() < 2 {
            return Err(reject("file:// must name an absolute local path"));
        }
        RemoteScheme::File
    } else if url.contains("://") {
        return Err(reject(
            "scheme must be https://, ssh://, or file:// (or scp-like user@host:path)",
        ));
    } else {
        check_scp_like(url)?;
        RemoteScheme::ScpLike
    };

    Ok(RemoteUrl {
        url: url.to_owned(),
        scheme,
    })
}

/// Git's own rule (`transport_get`): a run of URL-scheme characters
/// immediately followed by `::` selects a remote helper (`ext::`, `fd::`, …).
fn is_transport_helper(url: &str) -> bool {
    let b = url.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        let ok = c.is_ascii_alphabetic()
            || (i > 0 && (c.is_ascii_digit() || c == b'+' || c == b'-' || c == b'.'));
        if !ok {
            break;
        }
        i += 1;
    }
    i > 0 && b[i..].starts_with(b"::")
}

/// `rest` follows `https://` or `ssh://`: `[userinfo@]host[:port]/path`.
fn check_authority_url(rest: &str, user_allowed: bool) -> Result<()> {
    let (authority, path) = match rest.find('/') {
        Some(slash) => rest.split_at(slash),
        None => (rest, ""),
    };
    let host = match authority.rfind('@') {
        Some(at) => {
            let userinfo = &authority[..at];
            if !user_allowed || userinfo.contains(':') {
                return Err(reject("must not embed credentials"));
            }
            check_user(userinfo)?;
            &authority[at + 1..]
        }
        None => authority,
    };
    check_host(host)?;
    if path.len() < 2 {
        return Err(reject("must name a repository path"));
    }
    Ok(())
}

/// Scp-like `[user@]host:path`: git's rule is a `:` with no `/` before it.
fn check_scp_like(url: &str) -> Result<()> {
    let colon = match url.find(':') {
        Some(c) if !url[..c].contains('/') => c,
        _ => {
            return Err(reject(
                "must be https://, ssh://, file://, or scp-like user@host:path",
            ))
        }
    };
    let (userhost, path) = (&url[..colon], &url[colon + 1..]);
    // `user:pass@host:path` splits at the first colon, so the password and
    // the real host land in the path's first segment.
    let first_segment = path.split('/').next().unwrap_or("");
    if first_segment.contains('@') {
        return Err(reject("must not embed credentials"));
    }
    let host = match userhost.rfind('@') {
        Some(at) => {
            check_user(&userhost[..at])?;
            &userhost[at + 1..]
        }
        None => userhost,
    };
    check_host(host)?;
    if path.is_empty() {
        return Err(reject("must name a repository path"));
    }
    Ok(())
}

fn check_user(user: &str) -> Result<()> {
    if user.is_empty() || user.starts_with('-') || user.contains('@') {
        return Err(reject("has an invalid user name"));
    }
    Ok(())
}

fn check_host(host: &str) -> Result<()> {
    if host.is_empty() || host.starts_with('-') {
        return Err(reject("has an invalid host"));
    }
    Ok(())
}

/// Derive `remote_url` from `remote.origin.url` in `<repo_dir>/.git/config`
/// and validate it. Configuration problems are [`QuorumError::Usage`]
/// (exit 2); unexpected I/O failures are [`QuorumError::Io`] (exit 3).
pub fn derive_remote_url(repo_dir: &Path) -> Result<RemoteUrl> {
    let dotgit = repo_dir.join(".git");
    let meta = match std::fs::symlink_metadata(&dotgit) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(reject(format!(
                "cannot derive: {} does not exist; set remote_url explicitly",
                dotgit.display()
            )))
        }
        Err(e) => return Err(QuorumError::Io(format!("{}: {e}", dotgit.display()))),
    };
    if !meta.file_type().is_dir() {
        return Err(reject(format!(
            "cannot derive: {} is not a directory (gitfile or symlink); set remote_url explicitly",
            dotgit.display()
        )));
    }

    let config = dotgit.join("config");
    let text = read_config(&config)?;
    let mut urls = origin_urls(&text)?;
    match urls.len() {
        0 => Err(reject(format!(
            "cannot derive: {} has no remote.origin.url; set remote_url explicitly",
            config.display()
        ))),
        1 => validate_remote_url(&urls.remove(0)),
        _ => Err(reject(format!(
            "cannot derive: {} has more than one remote.origin.url; set remote_url explicitly",
            config.display()
        ))),
    }
}

fn read_config(path: &Path) -> Result<String> {
    let io = |e: std::io::Error| QuorumError::Io(format!("{}: {e}", path.display()));
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(reject(format!(
                "cannot derive: {} does not exist; set remote_url explicitly",
                path.display()
            )))
        }
        Err(e) => return Err(io(e)),
    };
    if !meta.file_type().is_file() {
        return Err(reject(format!(
            "cannot derive: {} is not a regular file",
            path.display()
        )));
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(io)?
        .take(CONFIG_READ_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() as u64 > CONFIG_READ_LIMIT {
        return Err(reject(format!(
            "cannot derive: {} exceeds {CONFIG_READ_LIMIT} bytes",
            path.display()
        )));
    }
    String::from_utf8(bytes).map_err(|_| {
        reject(format!(
            "cannot derive: {} is not valid UTF-8",
            path.display()
        ))
    })
}

fn malformed(what: &str) -> QuorumError {
    reject(format!("cannot derive: malformed .git/config ({what})"))
}

/// Every `remote.origin.url` value in `text`, in file order, following git's
/// config syntax (sections, legacy `[a.b]` headers, quoting, escapes, line
/// continuations, comments). Includes are plain keys here and are never
/// followed.
fn origin_urls(text: &str) -> Result<Vec<String>> {
    let text = text.replace("\r\n", "\n");
    let b = text.as_bytes();
    let mut i = 0;
    let mut in_origin = false;
    let mut urls = Vec::new();
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'#' || c == b';' {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if c == b'[' {
            let (name, sub, next) = parse_section(b, i + 1)?;
            in_origin = name.eq_ignore_ascii_case("remote") && sub.as_deref() == Some("origin");
            i = next;
        } else if c.is_ascii_alphabetic() {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'-') {
                i += 1;
            }
            let key = &text[start..i];
            while i < b.len() && (b[i] == b' ' || b[i] == b'\t') {
                i += 1;
            }
            let value = if i >= b.len() || b[i] == b'\n' {
                None
            } else if b[i] == b'=' {
                let (v, next) = parse_value(b, i + 1)?;
                i = next;
                Some(v)
            } else {
                return Err(malformed("invalid key"));
            };
            if in_origin && key.eq_ignore_ascii_case("url") {
                urls.push(value.ok_or_else(|| malformed("remote.origin.url has no value"))?);
            }
        } else {
            return Err(malformed("unexpected character"));
        }
    }
    Ok(urls)
}

/// Parse a section header after `[`. Returns `(name, subsection, next)`.
fn parse_section(b: &[u8], mut i: usize) -> Result<(String, Option<String>, usize)> {
    let start = i;
    while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'-' || b[i] == b'.') {
        i += 1;
    }
    let name = String::from_utf8_lossy(&b[start..i]).into_owned();
    if name.is_empty() {
        return Err(malformed("empty section name"));
    }
    if i < b.len() && b[i] == b']' {
        // Legacy `[section.subsection]`: git lowercases the whole header.
        let lower = name.to_ascii_lowercase();
        return Ok(match lower.split_once('.') {
            Some((n, s)) => (n.to_owned(), Some(s.to_owned()), i + 1),
            None => (lower, None, i + 1),
        });
    }
    while i < b.len() && (b[i] == b' ' || b[i] == b'\t') {
        i += 1;
    }
    if i >= b.len() || b[i] != b'"' {
        return Err(malformed("bad section header"));
    }
    i += 1;
    let mut sub = Vec::new();
    loop {
        match b.get(i) {
            None | Some(b'\n') => return Err(malformed("unterminated subsection")),
            Some(b'"') => break,
            Some(b'\\') => {
                i += 1;
                match b.get(i) {
                    None | Some(b'\n') => return Err(malformed("unterminated subsection")),
                    Some(&c) => sub.push(c),
                }
            }
            Some(&c) => sub.push(c),
        }
        i += 1;
    }
    i += 1;
    if b.get(i) != Some(&b']') {
        return Err(malformed("bad section header"));
    }
    let sub = String::from_utf8(sub).map_err(|_| malformed("subsection is not UTF-8"))?;
    Ok((name, Some(sub), i + 1))
}

/// Parse a value after `=`, mirroring git's `parse_value`. Returns the value
/// and the index just past its terminating newline.
fn parse_value(b: &[u8], mut i: usize) -> Result<(String, usize)> {
    let mut out = Vec::new();
    let mut quoted = false;
    let mut comment = false;
    let mut pending_spaces = 0usize;
    loop {
        let Some(&c) = b.get(i) else {
            if quoted {
                return Err(malformed("unterminated quote"));
            }
            break;
        };
        i += 1;
        if c == b'\n' {
            if quoted {
                return Err(malformed("unterminated quote"));
            }
            break;
        }
        if comment {
            continue;
        }
        if c.is_ascii_whitespace() && !quoted {
            if !out.is_empty() {
                pending_spaces += 1;
            }
            continue;
        }
        if !quoted && (c == b';' || c == b'#') {
            comment = true;
            continue;
        }
        out.extend(std::iter::repeat(b' ').take(pending_spaces));
        pending_spaces = 0;
        match c {
            b'\\' => {
                let Some(&e) = b.get(i) else {
                    return Err(malformed("dangling backslash"));
                };
                i += 1;
                match e {
                    b'\n' => {}
                    b't' => out.push(b'\t'),
                    b'b' => out.push(0x08),
                    b'n' => out.push(b'\n'),
                    b'\\' | b'"' => out.push(e),
                    _ => return Err(malformed("invalid escape")),
                }
            }
            b'"' => quoted = !quoted,
            _ => out.push(c),
        }
    }
    let value = String::from_utf8(out).map_err(|_| malformed("value is not UTF-8"))?;
    Ok((value, i))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_follows_git_value_syntax() {
        let cfg = "[core]\n\tbare = false ; c\n[remote \"origin\"] # c\n\turl = \"https://h/a b\" ; trailing\n";
        assert_eq!(origin_urls(cfg).unwrap(), vec!["https://h/a b"]);
        let cfg = "[remote.origin]\nURL = https://h/\\\nrepo.git\n";
        assert_eq!(origin_urls(cfg).unwrap(), vec!["https://h/repo.git"]);
        let cfg = "[Remote \"Origin\"]\nurl = https://h/x\n[remote \"origin\"]\nfetch = x\n";
        assert!(origin_urls(cfg).unwrap().is_empty());
        let cfg = "[remote \"origin\"]\nurl = a\\nb\n";
        assert_eq!(origin_urls(cfg).unwrap(), vec!["a\nb"]);
    }

    #[test]
    fn parser_rejects_malformed_input_as_usage() {
        for cfg in [
            "[remote \"origin\"\nurl = x\n",
            "[remote \"origin\"]\nurl = \"x\n",
            "[remote \"origin\"]\nurl\n",
            "[remote \"origin\"]\nurl = x\\q\n",
            "[remote \"origin\"]\n.url = x\n",
            "[]\n",
        ] {
            let err = origin_urls(cfg).unwrap_err();
            assert!(matches!(err, QuorumError::Usage(_)), "{cfg:?}: {err:?}");
        }
    }

    #[test]
    fn scheme_maps_to_git_protocol() {
        assert_eq!(RemoteScheme::Https.protocol(), "https");
        assert_eq!(RemoteScheme::Ssh.protocol(), "ssh");
        assert_eq!(RemoteScheme::ScpLike.protocol(), "ssh");
        assert_eq!(RemoteScheme::File.protocol(), "file");
    }
}
