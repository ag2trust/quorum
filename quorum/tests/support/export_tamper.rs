//! A run-side tamper of the clone-mode export (sandboxed-workspace plan §12):
//! a `git` wrapper placed first on the daemon's `PATH`.
//!
//! The export runs `git` by name under its allowlisted environment, which
//! keeps the daemon's `PATH` (`quorum/src/serve/export.rs`, `RunExport::new`
//! and `export_env`), so the wrapper needs no hook in the daemon. Every call
//! is delegated to the real git. Only after a successful
//! `bundle create <state dir>/runs/<run>/outbox/delivery.bundle` does it
//! apply the armed [`Tamper`], standing in for a run that rewrites its own
//! outbox once the export finished. Nothing is tampered until [`ExportTamper::arm`]
//! is called, and every applied tamper appends `<mode> <bundle path>` to
//! [`ExportTamper::applied`].
//!
//! Include with `#[path = "support/export_tamper.rs"] mod export_tamper;`
//! next to `#[path = "support/hostile_git.rs"] mod hostile_git;`.

#![allow(dead_code)]

use crate::hostile_git::{git, real_git, write_executable, BundleScene};
use quorum_core::git::ObjectFormat;
use std::path::{Path, PathBuf};

/// What the wrapper does to a finished export.
#[derive(Clone, Debug)]
pub enum Tamper {
    /// Replace `delivery.bundle` with a symbolic link to this file.
    SymlinkBundle(PathBuf),
    /// Move the valid bundle into another outbox and replace the run's
    /// outbox directory with a symbolic link to that outbox.
    SymlinkOutbox,
    /// Replace `delivery.bundle` with a FIFO.
    Fifo,
    /// Append this many zero bytes to `delivery.bundle`.
    Grow(u64),
    /// Replace `delivery.bundle` with the foreign-blob bundle prepared by
    /// [`ExportTamper::arm_foreign_blob`], re-targeted at the run's branch.
    ForeignBlob,
}

pub struct ExportTamper {
    /// The directory holding the wrapper `git`; put it first on `PATH`.
    pub bin: PathBuf,
    ctl: PathBuf,
}

impl ExportTamper {
    /// Install the wrapper under `root`, unarmed.
    pub fn install(root: &Path) -> Self {
        let bin = root.join("tamper-bin");
        let ctl = root.join("tamper");
        std::fs::create_dir_all(&ctl).unwrap();
        write_executable(
            bin.join("git"),
            format!(
                r#"#!/bin/sh
real='{real}'
ctl='{ctl}'
"$real" "$@"
rc=$?
phase=0; prev=; out=; ref=
for a in "$@"; do
  case $phase in
    0) [ "$a" = bundle ] && [ "$prev" != -c ] && phase=1 ;;
    1) if [ "$a" = create ]; then phase=2; else phase=0; fi ;;
    2) case $a in -*) ;; *) out=$a; phase=3 ;; esac ;;
    3) ref=$a; phase=4 ;;
  esac
  prev=$a
done
case $out in
  */runs/*/outbox/delivery.bundle) ;;
  *) exit $rc ;;
esac
[ "$rc" -eq 0 ] && [ -f "$ctl/mode" ] || exit $rc
read -r mode arg < "$ctl/mode"
outbox=${{out%/delivery.bundle}}
case $mode in
  symlink-bundle) rm -f "$out" && ln -s "$arg" "$out" ;;
  symlink-outbox)
    other=$(mktemp -d "$ctl/other-run.XXXXXX") && mkdir "$other/outbox" &&
      mv "$out" "$other/outbox/delivery.bundle" && rmdir "$outbox" &&
      ln -s "$other/outbox" "$outbox" ;;
  fifo) rm -f "$out" && mkfifo "$out" ;;
  grow) head -c "$arg" /dev/zero >> "$out" ;;
  foreign-blob)
    {{ cat "$ctl/foreign.prefix"; printf '%s %s\n\n' "$(cat "$ctl/foreign.tip")" "$ref";
      cat "$ctl/foreign.pack"; }} > "$out" ;;
  *) false ;;
esac || {{ echo "export tamper $mode failed" >&2; exit 97; }}
printf '%s %s\n' "$mode" "$out" >> "$ctl/applied"
exit 0
"#,
                real = real_git().display(),
                ctl = ctl.display(),
            ),
        );
        ExportTamper { bin, ctl }
    }

    /// Apply `tamper` to every later export.
    pub fn arm(&self, tamper: &Tamper) {
        let mode = match tamper {
            Tamper::SymlinkBundle(target) => format!("symlink-bundle {}", target.display()),
            Tamper::SymlinkOutbox => "symlink-outbox".into(),
            Tamper::Fifo => "fifo".into(),
            Tamper::Grow(bytes) => format!("grow {bytes}"),
            Tamper::ForeignBlob => {
                assert!(
                    self.ctl.join("foreign.pack").is_file(),
                    "arm_foreign_blob first"
                );
                "foreign-blob".into()
            }
        };
        // Written aside and renamed, so the wrapper never reads half a mode.
        let tmp = self.ctl.join("mode.tmp");
        std::fs::write(&tmp, format!("{mode}\n")).unwrap();
        std::fs::rename(tmp, self.ctl.join("mode")).unwrap();
    }

    /// Prepare the slice 8 foreign-blob bundle ([`BundleScene::foreign_blob`])
    /// over `base`: a child of `base` whose tree is `README.md` at
    /// `readme_blob` plus `foreign_blob`, which the pack omits. `foreign_head`
    /// is the commit that holds `foreign_blob` in the private repository.
    pub fn arm_foreign_blob(
        &self,
        base: &str,
        readme_blob: &str,
        foreign_head: &str,
        foreign_blob: &str,
    ) {
        let dir = self.ctl.join("attacker");
        let out = self.ctl.join("bundles");
        for path in [&dir, &out] {
            std::fs::create_dir_all(path).unwrap();
        }
        git(&dir, &["init", "-q", "--object-format=sha1"]);
        let scene = BundleScene {
            dir,
            out,
            format: ObjectFormat::Sha1,
            // Replaced by the run's own ref when the wrapper writes it.
            branch: "placeholder".into(),
            start: base.into(),
            start_blob: readme_blob.into(),
            foreign: foreign_head.into(),
            foreign_blob: foreign_blob.into(),
            stray: String::new(),
        };
        let bundle = scene.foreign_blob();
        assert_eq!(bundle.prerequisites, vec![base.to_string()]);
        let bytes = std::fs::read(&bundle.path).unwrap();
        let end = bytes.windows(2).position(|w| w == b"\n\n").unwrap();
        let header = std::str::from_utf8(&bytes[..end]).unwrap();
        // Signature, capabilities, and prerequisites; the ref line is
        // written per run.
        let prefix: String = header
            .lines()
            .filter(|line| line.starts_with(['#', '@', '-']))
            .map(|line| format!("{line}\n"))
            .collect();
        std::fs::write(self.ctl.join("foreign.prefix"), prefix).unwrap();
        std::fs::write(self.ctl.join("foreign.tip"), &bundle.tip).unwrap();
        std::fs::write(self.ctl.join("foreign.pack"), &bytes[end + 2..]).unwrap();
        self.arm(&Tamper::ForeignBlob);
    }

    /// The bundle path of every applied tamper, in order.
    pub fn applied(&self) -> Vec<PathBuf> {
        std::fs::read_to_string(self.ctl.join("applied"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.split_once(' '))
            .map(|(_, path)| PathBuf::from(path))
            .collect()
    }

    /// The daemon state directory the tampered outboxes live under
    /// (`<state dir>/runs/<run>/outbox/delivery.bundle`).
    pub fn state_dir(&self) -> Option<PathBuf> {
        self.applied()
            .first()
            .and_then(|bundle| bundle.ancestors().nth(4).map(Path::to_path_buf))
    }
}
