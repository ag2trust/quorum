//! The daemon-private repository used by clone workspace mode.
//!
//! See `docs/2026-11-12-sandboxed-workspace-technical-spec.md` and §7 of
//! `docs/2026-11-12-sandboxed-workspace-implementation-plan.md`. This slice
//! carries only `remote_url` validation and derivation ([`url`]); create,
//! verify, and fetch operations land in later slices.

pub mod url;

pub use url::{derive_remote_url, validate_remote_url, RemoteScheme, RemoteUrl};
