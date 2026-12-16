//! Source scan: every production spawn of a provider CLI name
//! (`claude`/`codex`/`grok`) must go through the configured `agent_bin`
//! path (`Command::new(bin)`, `bin` coming from `agent_bin.unwrap_or(...)`),
//! never a literal `Command::new("claude"|"codex"|"grok")`. That literal
//! would bypass the configured absolute provider path. Mirrors the
//! `Command::new("git")` scan in `quorum-core/src/git.rs`.

use std::path::{Path, PathBuf};

const BANNED: &[&str] = &[
    "Command::new(\"claude\")",
    "Command::new(\"codex\")",
    "Command::new(\"grok\")",
];

fn production_sources(dir: &Path, sources: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            production_sources(&path, sources);
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && path.file_name().is_none_or(|name| name != "tests.rs")
        {
            sources.push(path);
        }
    }
}

/// Banned bypass strings present in `source`'s production code, i.e. before
/// the `#[cfg(test)]\nmod tests {` boundary. Unit-test modules intentionally
/// construct fixture CLI processes (`claude_available`, `codex_available`,
/// `grok_available`, `real_cli_*`); production source precedes the module in
/// this project.
fn production_bypasses(source: &str) -> Vec<&'static str> {
    let production = source.split("#[cfg(test)]\nmod tests {").next().unwrap();
    BANNED
        .iter()
        .copied()
        .filter(|bypass| production.contains(bypass))
        .collect()
}

#[test]
fn production_provider_cli_spawns_use_agent_bin() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut sources = Vec::new();
    production_sources(&workspace.join("quorum-core/src"), &mut sources);
    production_sources(&workspace.join("quorum/src"), &mut sources);

    for source_path in sources {
        let source = std::fs::read_to_string(&source_path).unwrap();
        let bypasses = production_bypasses(&source);
        assert!(
            bypasses.is_empty(),
            "production provider spawn bypasses agent_bin in {}: {bypasses:?}",
            source_path.display()
        );
    }
}

#[test]
fn scan_catches_a_planted_direct_spawn_outside_tests() {
    for name in ["claude", "codex", "grok"] {
        let planted = format!("fn spawn() {{ let mut cmd = Command::new(\"{name}\"); }}\n");
        assert_eq!(
            production_bypasses(&planted),
            vec![format!("Command::new(\"{name}\")")],
            "{name}"
        );
    }
}

#[test]
fn scan_ignores_a_direct_spawn_inside_the_test_module() {
    let fixture = "fn spawn(bin: &str) { let _ = Command::new(bin); }\n\
         #[cfg(test)]\n\
         mod tests {\n\
         \x20   fn codex_available() -> bool {\n\
         \x20       Command::new(\"codex\").arg(\"--version\").output().is_ok()\n\
         \x20   }\n\
         }\n";
    assert!(production_bypasses(fixture).is_empty());
}
