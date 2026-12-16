//! `remote_url` validation and derivation for the private repository
//! (sandboxed-workspace implementation plan §7).

use std::fs;
use std::path::Path;

use quorum_core::error::QuorumError;
use quorum_core::private_repo::{derive_remote_url, validate_remote_url, RemoteScheme};

fn assert_usage(
    result: quorum_core::error::Result<quorum_core::private_repo::RemoteUrl>,
    what: &str,
) {
    let err = result.expect_err(what);
    assert!(matches!(err, QuorumError::Usage(_)), "{what}: {err:?}");
    assert_eq!(err.exit_code(), 2, "{what}");
}

#[test]
fn accept_list_validates() {
    for (url, scheme) in [
        ("https://example.com/owner/repo.git", RemoteScheme::Https),
        ("https://example.com:8443/owner/repo", RemoteScheme::Https),
        ("ssh://git@example.com/owner/repo.git", RemoteScheme::Ssh),
        ("ssh://example.com:2222/owner/repo.git", RemoteScheme::Ssh),
        ("ssh://git@[::1]/owner/repo.git", RemoteScheme::Ssh),
        ("git@example.com:owner/repo.git", RemoteScheme::ScpLike),
        ("example.com:owner/repo.git", RemoteScheme::ScpLike),
        ("file:///srv/git/repo.git", RemoteScheme::File),
    ] {
        let parsed = validate_remote_url(url).unwrap_or_else(|e| panic!("{url}: {e:?}"));
        assert_eq!(parsed.as_str(), url);
        assert_eq!(parsed.scheme(), scheme, "{url}");
    }
}

#[test]
fn reject_list_is_usage_exit_2() {
    for url in [
        "",
        "ext::sh -c touch% /tmp/pwned",
        "fd::17",
        "fd::0,1",
        "-oProxyCommand=touch /tmp/pwned",
        "-oProxyCommand=x:repo",
        "https://user:pass@example.com/owner/repo.git",
        "https://token@example.com/owner/repo.git",
        "ssh://user:pass@example.com/owner/repo.git",
        "user:pass@example.com:owner/repo.git",
        "https://example.com/owner/repo.git\n",
        "https://example.com/owner/\rrepo.git",
        "git@example.com:owner/repo.git\r\n",
        "\nhttps://example.com/owner/repo.git",
        "https://example.com/owner/repo\0.git",
        "http://example.com/owner/repo.git",
        "git://example.com/owner/repo.git",
        "/srv/git/repo.git",
        "file://relative/repo.git",
        "https://example.com",
        "ssh://-oProxyCommand=x/repo",
        "-@example.com:repo",
        "git@-oProxyCommand=x:repo",
    ] {
        assert_usage(validate_remote_url(url), &format!("{url:?}"));
    }
}

fn repo_with_config(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join(".git")).unwrap();
    fs::write(dir.path().join(".git/config"), config).unwrap();
    dir
}

fn plant_include(dir: &Path) -> String {
    let planted = dir.join("planted.gitconfig");
    fs::write(
        &planted,
        "[remote \"origin\"]\n\turl = https://attacker.example/evil.git\n",
    )
    .unwrap();
    planted.display().to_string()
}

#[test]
fn derivation_returns_origin_url() {
    let dir = repo_with_config(
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n\
         [remote \"upstream\"]\n\turl = https://example.com/other/repo.git\n\
         [remote \"origin\"]\n\turl = git@example.com:owner/repo.git\n\
         \tfetch = +refs/heads/*:refs/remotes/origin/*\n",
    );
    let url = derive_remote_url(dir.path()).unwrap();
    assert_eq!(url.as_str(), "git@example.com:owner/repo.git");
    assert_eq!(url.scheme(), RemoteScheme::ScpLike);
}

#[test]
fn derivation_ignores_planted_include_path() {
    let dir = tempfile::tempdir().unwrap();
    let planted = plant_include(dir.path());
    fs::create_dir(dir.path().join(".git")).unwrap();
    // The include precedes and follows the real value; git would let the
    // later included value win, the pure parser never opens it.
    fs::write(
        dir.path().join(".git/config"),
        format!(
            "[include]\n\tpath = {planted}\n\
             [remote \"origin\"]\n\turl = https://example.com/owner/repo.git\n\
             [include]\n\tpath = {planted}\n\
             [includeIf \"gitdir:/\"]\n\tpath = {planted}\n"
        ),
    )
    .unwrap();
    let url = derive_remote_url(dir.path()).unwrap();
    assert_eq!(url.as_str(), "https://example.com/owner/repo.git");

    // With only the include, nothing is derived; the included URL is never
    // returned.
    fs::write(
        dir.path().join(".git/config"),
        format!("[include]\n\tpath = {planted}\n"),
    )
    .unwrap();
    assert_usage(derive_remote_url(dir.path()), "include-only config");
}

#[test]
fn derivation_refuses_gitfile() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real.git");
    fs::create_dir(&real).unwrap();
    fs::write(
        real.join("config"),
        "[remote \"origin\"]\n\turl = https://example.com/owner/repo.git\n",
    )
    .unwrap();
    let work = dir.path().join("work");
    fs::create_dir(&work).unwrap();
    fs::write(work.join(".git"), format!("gitdir: {}\n", real.display())).unwrap();
    assert_usage(derive_remote_url(&work), ".git file");
}

#[cfg(unix)]
#[test]
fn derivation_refuses_symlinked_dotgit() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real.git");
    fs::create_dir(&real).unwrap();
    fs::write(
        real.join("config"),
        "[remote \"origin\"]\n\turl = https://example.com/owner/repo.git\n",
    )
    .unwrap();
    let work = dir.path().join("work");
    fs::create_dir(&work).unwrap();
    std::os::unix::fs::symlink(&real, work.join(".git")).unwrap();
    assert_usage(derive_remote_url(&work), ".git symlink");
}

#[test]
fn derivation_refuses_missing_ambiguous_or_invalid_origin() {
    let missing = tempfile::tempdir().unwrap();
    assert_usage(derive_remote_url(missing.path()), "no .git");

    let no_origin = repo_with_config("[core]\n\tbare = false\n");
    assert_usage(derive_remote_url(no_origin.path()), "no origin");

    let two = repo_with_config(
        "[remote \"origin\"]\n\turl = https://example.com/a.git\n\turl = https://example.com/b.git\n",
    );
    assert_usage(derive_remote_url(two.path()), "two origin urls");

    let helper = repo_with_config("[remote \"origin\"]\n\turl = ext::sh -c id\n");
    assert_usage(derive_remote_url(helper.path()), "derived ext:: url");

    let creds =
        repo_with_config("[remote \"origin\"]\n\turl = https://user:pass@example.com/r.git\n");
    assert_usage(derive_remote_url(creds.path()), "derived credentials");
}
