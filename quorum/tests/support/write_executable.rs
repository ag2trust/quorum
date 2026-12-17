//! Race-free creation of executable test fixtures (git shims, fake providers).
//!
//! Shared by the `quorum` unit tests (`crate::test_exec`), the integration
//! suites, and `hostile_git.rs`.

#![allow(dead_code)]

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};

/// Write an executable script at `path` (mode 0755), replacing any file there.
///
/// The file is written by a child `cat`, never through a descriptor in this
/// process: a test thread that forks while this process holds a writable
/// descriptor for the script hands that descriptor to its child until exec, and
/// exec'ing the script then fails with ETXTBSY ("Text file busy"). The child
/// never forks while it holds the descriptor, and it has exited before this
/// returns, so no process holds the script open for writing afterwards.
pub fn write_executable(path: impl AsRef<Path>, body: impl AsRef<[u8]>) {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .args(["-c", "exec /bin/cat > \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_ref())
        .unwrap();
    let status = child.wait().unwrap();
    assert!(
        status.success(),
        "writing {} failed: {status}",
        path.display()
    );
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}
