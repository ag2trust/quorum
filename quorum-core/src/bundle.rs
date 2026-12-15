//! Pure-Rust parser for the header of an untrusted git bundle (spec rules 4–7).
//!
//! The header is parsed before any git process reads the file. The first failure rejects the
//! bundle with a stable [`RuleCode`]; I/O failures of the underlying reader are reported
//! separately as [`ScanError::Io`] because they are not a defect of the bundle.

use std::fmt;
use std::io::{self, BufRead, Read};

use crate::git::ObjectFormat;

/// Maximum size of the bundle header, including the terminating empty line.
pub const MAX_HEADER_BYTES: u64 = 64 * 1024;
/// Maximum number of prerequisite lines in an accepted header.
pub const MAX_PREREQUISITES: usize = 64;
/// Maximum length, in bytes, of the free-form detail carried by a [`Rejection`].
pub const MAX_DETAIL_BYTES: usize = 256;

/// Stable verification rule codes, one per rejection class of the bundle import.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RuleCode {
    UnsafeFile,
    OversizedBundle,
    MalformedHeader,
    UnsupportedBundle,
    UnexpectedRefs,
    NoPrerequisite,
    MalformedPack,
    OversizedObject,
    TooManyObjects,
    FsckFailed,
    BadPrerequisite,
    ForeignDeltaBase,
    ForeignObject,
    UnrelatedHistory,
    MergeNotCompleted,
    NoNewCommits,
    NewRoot,
    TooManyCommits,
    OversizedBlob,
    Resource,
}

impl RuleCode {
    /// Every rule code, in spec order.
    pub const ALL: [RuleCode; 20] = [
        RuleCode::UnsafeFile,
        RuleCode::OversizedBundle,
        RuleCode::MalformedHeader,
        RuleCode::UnsupportedBundle,
        RuleCode::UnexpectedRefs,
        RuleCode::NoPrerequisite,
        RuleCode::MalformedPack,
        RuleCode::OversizedObject,
        RuleCode::TooManyObjects,
        RuleCode::FsckFailed,
        RuleCode::BadPrerequisite,
        RuleCode::ForeignDeltaBase,
        RuleCode::ForeignObject,
        RuleCode::UnrelatedHistory,
        RuleCode::MergeNotCompleted,
        RuleCode::NoNewCommits,
        RuleCode::NewRoot,
        RuleCode::TooManyCommits,
        RuleCode::OversizedBlob,
        RuleCode::Resource,
    ];

    /// The stable kebab-case code.
    pub fn as_str(self) -> &'static str {
        match self {
            RuleCode::UnsafeFile => "unsafe-file",
            RuleCode::OversizedBundle => "oversized-bundle",
            RuleCode::MalformedHeader => "malformed-header",
            RuleCode::UnsupportedBundle => "unsupported-bundle",
            RuleCode::UnexpectedRefs => "unexpected-refs",
            RuleCode::NoPrerequisite => "no-prerequisite",
            RuleCode::MalformedPack => "malformed-pack",
            RuleCode::OversizedObject => "oversized-object",
            RuleCode::TooManyObjects => "too-many-objects",
            RuleCode::FsckFailed => "fsck-failed",
            RuleCode::BadPrerequisite => "bad-prerequisite",
            RuleCode::ForeignDeltaBase => "foreign-delta-base",
            RuleCode::ForeignObject => "foreign-object",
            RuleCode::UnrelatedHistory => "unrelated-history",
            RuleCode::MergeNotCompleted => "merge-not-completed",
            RuleCode::NoNewCommits => "no-new-commits",
            RuleCode::NewRoot => "new-root",
            RuleCode::TooManyCommits => "too-many-commits",
            RuleCode::OversizedBlob => "oversized-blob",
            RuleCode::Resource => "resource",
        }
    }
}

impl fmt::Display for RuleCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A bundle rejection: a stable rule code plus a short, bounded, human-readable detail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejection {
    pub code: RuleCode,
    pub detail: String,
}

impl Rejection {
    /// Builds a rejection, truncating `detail` to [`MAX_DETAIL_BYTES`] on a char boundary.
    pub fn new(code: RuleCode, detail: impl Into<String>) -> Self {
        let mut detail = detail.into();
        if detail.len() > MAX_DETAIL_BYTES {
            let mut end = MAX_DETAIL_BYTES;
            while !detail.is_char_boundary(end) {
                end -= 1;
            }
            detail.truncate(end);
        }
        Rejection { code, detail }
    }
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)
    }
}

impl std::error::Error for Rejection {}

/// Failure of a pre-git scan: either the bundle is rejected, or reading it failed.
#[derive(Debug)]
pub enum ScanError {
    Rejected(Rejection),
    Io(io::Error),
}

impl ScanError {
    pub(crate) fn reject(code: RuleCode, detail: impl Into<String>) -> Self {
        ScanError::Rejected(Rejection::new(code, detail))
    }

    /// The rule code when this is a rejection.
    pub fn code(&self) -> Option<RuleCode> {
        match self {
            ScanError::Rejected(r) => Some(r.code),
            ScanError::Io(_) => None,
        }
    }
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScanError::Rejected(r) => write!(f, "bundle rejected: {r}"),
            ScanError::Io(e) => write!(f, "reading bundle failed: {e}"),
        }
    }
}

impl std::error::Error for ScanError {}

impl From<Rejection> for ScanError {
    fn from(r: Rejection) -> Self {
        ScanError::Rejected(r)
    }
}

/// Bundle format version named by the signature line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleVersion {
    V2,
    V3,
}

/// An accepted bundle header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleHeader {
    pub version: BundleVersion,
    /// Prerequisite OIDs (lowercase hex), in header order.
    pub prerequisites: Vec<String>,
    /// OID (lowercase hex) of the single `refs/heads/<task branch>` ref.
    pub tip: String,
    /// Byte offset of the pack data from the start of the bundle.
    pub pack_offset: u64,
}

pub(crate) fn oid_len(format: ObjectFormat) -> usize {
    match format {
        ObjectFormat::Sha1 => 20,
        ObjectFormat::Sha256 => 32,
    }
}

fn format_name(format: ObjectFormat) -> &'static str {
    match format {
        ObjectFormat::Sha1 => "sha1",
        ObjectFormat::Sha256 => "sha256",
    }
}

fn malformed(detail: impl Into<String>) -> ScanError {
    ScanError::reject(RuleCode::MalformedHeader, detail)
}

fn is_lower_hex_oid(bytes: &[u8], format: ObjectFormat) -> bool {
    bytes.len() == oid_len(format) * 2
        && bytes
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
}

fn oid_string(bytes: &[u8]) -> String {
    // Only called after `is_lower_hex_oid`, so the bytes are ASCII.
    bytes.iter().map(|&b| b as char).collect()
}

/// Parses and validates the bundle header (spec rules 4–7).
///
/// Consumes exactly the header bytes, including the terminating empty line, so the same
/// reader is positioned at the start of the pack on success. Accepts only a v2 (SHA-1
/// repository) or v3 bundle whose single ref is `refs/heads/<branch>` and which names
/// between 1 and [`MAX_PREREQUISITES`] prerequisites.
pub fn parse_header<R: BufRead>(
    reader: &mut R,
    format: ObjectFormat,
    branch: &str,
) -> Result<BundleHeader, ScanError> {
    let expected_ref = format!("refs/heads/{branch}");
    let mut consumed: u64 = 0;
    let mut line = Vec::new();

    let version = match read_header_line(reader, &mut consumed, &mut line)? {
        b"# v2 git bundle" => BundleVersion::V2,
        b"# v3 git bundle" => BundleVersion::V3,
        _ => return Err(malformed("first line is not a v2 or v3 bundle signature")),
    };
    if version == BundleVersion::V2 && format != ObjectFormat::Sha1 {
        return Err(ScanError::reject(
            RuleCode::UnsupportedBundle,
            "v2 bundle for a non-SHA-1 repository",
        ));
    }

    let mut bundle_format = ObjectFormat::Sha1;
    let mut seen_format_capability = false;
    let mut in_capabilities = version == BundleVersion::V3;
    let mut prerequisites = Vec::new();
    let mut refs: Vec<(String, Vec<u8>)> = Vec::new();

    loop {
        let current = read_header_line(reader, &mut consumed, &mut line)?;
        if current.is_empty() {
            break;
        }
        if let Some(capability) = current.strip_prefix(b"@") {
            if !in_capabilities {
                return Err(malformed("capability line outside the v3 capability block"));
            }
            match capability.strip_prefix(b"object-format=") {
                Some(_) if seen_format_capability => {
                    return Err(malformed("duplicate object-format capability"));
                }
                Some(b"sha1") => bundle_format = ObjectFormat::Sha1,
                Some(b"sha256") => bundle_format = ObjectFormat::Sha256,
                Some(_) => {
                    return Err(ScanError::reject(
                        RuleCode::UnsupportedBundle,
                        "unknown object-format capability value",
                    ))
                }
                None => {
                    return Err(ScanError::reject(
                        RuleCode::UnsupportedBundle,
                        "capability other than object-format",
                    ))
                }
            }
            seen_format_capability = true;
            continue;
        }
        if in_capabilities {
            in_capabilities = false;
            if bundle_format != format {
                return Err(ScanError::reject(
                    RuleCode::UnsupportedBundle,
                    format!(
                        "bundle object format {} does not match repository format {}",
                        format_name(bundle_format),
                        format_name(format)
                    ),
                ));
            }
        }
        if let Some(rest) = current.strip_prefix(b"-") {
            // `-<oid>` optionally followed by ` <comment>`.
            let (oid, _comment) = match rest.iter().position(|&b| b == b' ') {
                Some(i) => (&rest[..i], &rest[i + 1..]),
                None => (rest, &rest[rest.len()..]),
            };
            if !is_lower_hex_oid(oid, format) {
                return Err(malformed("prerequisite is not a well-formed object id"));
            }
            if prerequisites.len() == MAX_PREREQUISITES {
                return Err(malformed(format!(
                    "more than {MAX_PREREQUISITES} prerequisites"
                )));
            }
            prerequisites.push(oid_string(oid));
        } else {
            // `<oid> <refname>`.
            let Some(space) = current.iter().position(|&b| b == b' ') else {
                return Err(malformed("ref line has no name"));
            };
            let (oid, name) = (&current[..space], &current[space + 1..]);
            if !is_lower_hex_oid(oid, format) {
                return Err(malformed("ref line object id is not well-formed"));
            }
            if name.is_empty() {
                return Err(malformed("ref line has an empty name"));
            }
            refs.push((oid_string(oid), name.to_vec()));
        }
    }

    // A v3 header with only capabilities still has to match the repository's format.
    if in_capabilities && bundle_format != format {
        return Err(ScanError::reject(
            RuleCode::UnsupportedBundle,
            "bundle object format does not match repository format",
        ));
    }

    let tip = match refs.as_slice() {
        [(oid, name)] if name.as_slice() == expected_ref.as_bytes() => oid.clone(),
        [(_, name)] => {
            return Err(ScanError::reject(
                RuleCode::UnexpectedRefs,
                format!(
                    "ref {} is not {expected_ref}",
                    name.escape_ascii().to_string()
                ),
            ))
        }
        _ => {
            return Err(ScanError::reject(
                RuleCode::UnexpectedRefs,
                format!("expected exactly one ref, found {}", refs.len()),
            ))
        }
    };
    if prerequisites.is_empty() {
        return Err(ScanError::reject(
            RuleCode::NoPrerequisite,
            "bundle has no prerequisites",
        ));
    }

    Ok(BundleHeader {
        version,
        prerequisites,
        tip,
        pack_offset: consumed,
    })
}

/// Reads one `\n`-terminated header line into `buf` without the terminator, enforcing the
/// header byte budget and rejecting NUL bytes.
fn read_header_line<'a, R: BufRead>(
    reader: &mut R,
    consumed: &mut u64,
    buf: &'a mut Vec<u8>,
) -> Result<&'a [u8], ScanError> {
    buf.clear();
    let remaining = MAX_HEADER_BYTES - *consumed;
    let n = reader
        .by_ref()
        .take(remaining)
        .read_until(b'\n', buf)
        .map_err(ScanError::Io)?;
    *consumed += n as u64;
    if buf.last() != Some(&b'\n') {
        return Err(if *consumed >= MAX_HEADER_BYTES {
            malformed(format!("header exceeds {MAX_HEADER_BYTES} bytes"))
        } else {
            malformed("header ends before its terminating empty line")
        });
    }
    buf.pop();
    if buf.contains(&0) {
        return Err(malformed("header line contains NUL"));
    }
    Ok(buf.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BRANCH: &str = "quorum/task-7";

    fn oid(format: ObjectFormat, fill: char) -> String {
        fill.to_string().repeat(oid_len(format) * 2)
    }

    fn header(lines: &[String]) -> Vec<u8> {
        let mut out = Vec::new();
        for line in lines {
            out.extend_from_slice(line.as_bytes());
            out.push(b'\n');
        }
        out.push(b'\n');
        out
    }

    fn good_v2() -> Vec<String> {
        vec![
            "# v2 git bundle".into(),
            format!("-{} base commit subject", oid(ObjectFormat::Sha1, 'a')),
            format!("{} refs/heads/{BRANCH}", oid(ObjectFormat::Sha1, 'b')),
        ]
    }

    fn good_v3(format: ObjectFormat) -> Vec<String> {
        vec![
            "# v3 git bundle".into(),
            format!("@object-format={}", format_name(format)),
            format!("-{}", oid(format, 'a')),
            format!("{} refs/heads/{BRANCH}", oid(format, 'b')),
        ]
    }

    fn parse(bytes: &[u8], format: ObjectFormat) -> Result<BundleHeader, ScanError> {
        parse_header(&mut &bytes[..], format, BRANCH)
    }

    fn code(bytes: &[u8], format: ObjectFormat) -> RuleCode {
        parse(bytes, format)
            .expect_err("header must be rejected")
            .code()
            .expect("rejection, not I/O")
    }

    #[test]
    fn rule_codes_are_the_spec_kebab_case_codes() {
        let codes: Vec<&str> = RuleCode::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(
            codes,
            [
                "unsafe-file",
                "oversized-bundle",
                "malformed-header",
                "unsupported-bundle",
                "unexpected-refs",
                "no-prerequisite",
                "malformed-pack",
                "oversized-object",
                "too-many-objects",
                "fsck-failed",
                "bad-prerequisite",
                "foreign-delta-base",
                "foreign-object",
                "unrelated-history",
                "merge-not-completed",
                "no-new-commits",
                "new-root",
                "too-many-commits",
                "oversized-blob",
                "resource",
            ]
        );
        assert_eq!(RuleCode::ForeignDeltaBase.to_string(), "foreign-delta-base");
    }

    #[test]
    fn rejection_detail_is_bounded() {
        let r = Rejection::new(RuleCode::MalformedPack, "é".repeat(1000));
        assert!(r.detail.len() <= MAX_DETAIL_BYTES);
        assert_eq!(r.code, RuleCode::MalformedPack);
    }

    #[test]
    fn accepts_v2_sha1_and_positions_reader_at_pack() {
        let mut bytes = header(&good_v2());
        let pack_offset = bytes.len() as u64;
        bytes.extend_from_slice(b"PACKrest");
        let mut reader = &bytes[..];
        let parsed = parse_header(&mut reader, ObjectFormat::Sha1, BRANCH).unwrap();
        assert_eq!(parsed.version, BundleVersion::V2);
        assert_eq!(parsed.prerequisites, vec![oid(ObjectFormat::Sha1, 'a')]);
        assert_eq!(parsed.tip, oid(ObjectFormat::Sha1, 'b'));
        assert_eq!(parsed.pack_offset, pack_offset);
        assert_eq!(reader, b"PACKrest");
    }

    #[test]
    fn accepts_v3_for_both_formats() {
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let parsed = parse(&header(&good_v3(format)), format).unwrap();
            assert_eq!(parsed.version, BundleVersion::V3);
            assert_eq!(parsed.tip, oid(format, 'b'));
            assert_eq!(parsed.prerequisites, vec![oid(format, 'a')]);
        }
        // v3 without a capability defaults to SHA-1.
        let mut lines = good_v3(ObjectFormat::Sha1);
        lines.remove(1);
        assert!(parse(&header(&lines), ObjectFormat::Sha1).is_ok());
    }

    #[test]
    fn accepts_exactly_64_prerequisites() {
        let mut lines = good_v2();
        let prereq = lines.remove(1);
        for _ in 0..MAX_PREREQUISITES {
            lines.insert(1, prereq.clone());
        }
        let parsed = parse(&header(&lines), ObjectFormat::Sha1).unwrap();
        assert_eq!(parsed.prerequisites.len(), MAX_PREREQUISITES);
    }

    #[test]
    fn malformed_headers() {
        let sha1 = ObjectFormat::Sha1;
        let with_first = |first: &str| {
            let mut lines = good_v2();
            lines[0] = first.into();
            header(&lines)
        };
        assert_eq!(
            code(&with_first("# v1 git bundle"), sha1),
            RuleCode::MalformedHeader
        );
        assert_eq!(
            code(&with_first("# v4 git bundle"), sha1),
            RuleCode::MalformedHeader
        );
        assert_eq!(
            code(&with_first("# v2 git bundle "), sha1),
            RuleCode::MalformedHeader
        );
        assert_eq!(code(b"", sha1), RuleCode::MalformedHeader);

        // Over 64 KiB: a long prerequisite comment pushes the header past the limit.
        let mut lines = good_v2();
        lines[1] = format!("-{} {}", oid(sha1, 'a'), "x".repeat(70 * 1024));
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);

        // NUL in a ref name.
        let mut lines = good_v2();
        lines[2] = format!("{} refs/heads/{BRANCH}\0x", oid(sha1, 'b'));
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);

        // Bad hex: uppercase, non-hex, short, long, in prerequisite and ref.
        for bad in [
            oid(sha1, 'A'),
            oid(sha1, 'g'),
            oid(sha1, 'a')[..39].to_string(),
            format!("{}a", oid(sha1, 'a')),
        ] {
            let mut lines = good_v2();
            lines[1] = format!("-{bad}");
            assert_eq!(
                code(&header(&lines), sha1),
                RuleCode::MalformedHeader,
                "{bad}"
            );
            let mut lines = good_v2();
            lines[2] = format!("{bad} refs/heads/{BRANCH}");
            assert_eq!(
                code(&header(&lines), sha1),
                RuleCode::MalformedHeader,
                "{bad}"
            );
        }
        // A SHA-256 length OID in a SHA-1 repository is bad hex too.
        let mut lines = good_v2();
        lines[1] = format!("-{}", oid(ObjectFormat::Sha256, 'a'));
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);

        // More than 64 prerequisites.
        let mut lines = good_v2();
        for _ in 0..MAX_PREREQUISITES {
            lines.insert(1, format!("-{}", oid(sha1, 'c')));
        }
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);

        // Missing terminating empty line.
        let mut bytes = header(&good_v2());
        bytes.pop();
        assert_eq!(code(&bytes, sha1), RuleCode::MalformedHeader);

        // Capability line in v2, and a capability after the capability block in v3.
        let mut lines = good_v2();
        lines.insert(1, "@object-format=sha1".into());
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);
        let mut lines = good_v3(sha1);
        lines.push("@object-format=sha1".into());
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);

        // Ref line without a name.
        let mut lines = good_v2();
        lines[2] = oid(sha1, 'b');
        assert_eq!(code(&header(&lines), sha1), RuleCode::MalformedHeader);
    }

    #[test]
    fn unsupported_bundles() {
        let sha1 = ObjectFormat::Sha1;
        let sha256 = ObjectFormat::Sha256;
        let with_capability = |cap: &str| {
            let mut lines = good_v3(sha1);
            lines.insert(2, cap.into());
            header(&lines)
        };
        assert_eq!(
            code(&with_capability("@filter=blob:none"), sha1),
            RuleCode::UnsupportedBundle
        );
        assert_eq!(
            code(&with_capability("@unknown"), sha1),
            RuleCode::UnsupportedBundle
        );
        assert_eq!(
            code(&with_capability("@unknown=value"), sha1),
            RuleCode::UnsupportedBundle
        );

        // Object-format mismatch both ways.
        assert_eq!(
            code(&header(&good_v3(sha256)), sha1),
            RuleCode::UnsupportedBundle
        );
        assert_eq!(
            code(&header(&good_v3(sha1)), sha256),
            RuleCode::UnsupportedBundle
        );
        let mut lines = good_v3(sha1);
        lines[1] = "@object-format=md5".into();
        assert_eq!(code(&header(&lines), sha1), RuleCode::UnsupportedBundle);

        // v2 for a SHA-256 repository.
        assert_eq!(
            code(&header(&good_v2()), sha256),
            RuleCode::UnsupportedBundle
        );
    }

    #[test]
    fn unexpected_refs_and_missing_prerequisites() {
        let sha1 = ObjectFormat::Sha1;
        let tip = oid(sha1, 'b');
        let extra = |line: String| {
            let mut lines = good_v2();
            lines.push(line);
            header(&lines)
        };
        let replaced = |name: &str| {
            let mut lines = good_v2();
            lines[2] = format!("{tip} {name}");
            header(&lines)
        };
        let cases = [
            extra(format!("{tip} refs/heads/{BRANCH}")),
            extra(format!("{tip} refs/heads/other")),
            replaced("HEAD"),
            replaced("refs/heads/other"),
            replaced(&format!("refs/heads/{BRANCH}-x")),
            replaced(&format!("refs/tags/{BRANCH}")),
            replaced(&format!("refs/remotes/origin/{BRANCH}")),
            replaced(BRANCH),
            replaced(&format!("refs/heads/{BRANCH} ")),
        ];
        for case in cases {
            assert_eq!(code(&case, sha1), RuleCode::UnexpectedRefs);
        }
        // Zero refs.
        let mut lines = good_v2();
        lines.pop();
        assert_eq!(code(&header(&lines), sha1), RuleCode::UnexpectedRefs);

        // Zero prerequisites.
        let mut lines = good_v2();
        lines.remove(1);
        assert_eq!(code(&header(&lines), sha1), RuleCode::NoPrerequisite);
    }

    #[test]
    fn io_errors_are_not_rejections() {
        struct Failing;
        impl Read for Failing {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("boom"))
            }
        }
        let mut reader = io::BufReader::new(Failing);
        let err = parse_header(&mut reader, ObjectFormat::Sha1, BRANCH).unwrap_err();
        assert!(matches!(err, ScanError::Io(_)));
        assert_eq!(err.code(), None);
    }
}
