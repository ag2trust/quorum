//! Pure-Rust streaming pre-scan of the pack carried by an untrusted bundle (spec rule 8).
//!
//! Runs before any git process reads the pack. Every entry header is parsed and every zlib
//! stream is inflated into a fixed scratch buffer whose output is discarded, so memory stays
//! bounded regardless of the pack. Declared sizes are capped before inflation, and inflation
//! stops one byte past an entry's declared size, so CPU is bounded by the capped sizes. The
//! trailing checksum's length and position are checked here; its value is verified later by
//! `index-pack`.

use std::collections::BTreeSet;
use std::io::BufRead;

use flate2::{Decompress, FlushDecompress, Status};

use crate::bundle::{oid_len, RuleCode, ScanError};
use crate::git::ObjectFormat;

const SCRATCH_BYTES: usize = 32 * 1024;
/// Two little-endian base-128 varints of at most 10 bytes each.
const MAX_DELTA_HEADER_BYTES: usize = 20;

const OBJ_COMMIT: u8 = 1;
const OBJ_TAG: u8 = 4;
const OBJ_OFS_DELTA: u8 = 6;
const OBJ_REF_DELTA: u8 = 7;
const PACK_HEADER_BYTES: u64 = 12;

/// Caps enforced by [`prescan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrescanLimits {
    /// Maximum entry count declared by the pack header.
    pub max_objects: u64,
    /// Maximum declared size of any entry, and of any delta's declared result.
    pub max_blob_bytes: u64,
    /// Maximum sum of every entry's declared inflated size plus every delta's declared result
    /// size.
    pub max_inflated_bytes: u64,
}

impl Default for PrescanLimits {
    fn default() -> Self {
        PrescanLimits {
            max_objects: 100_000,
            max_blob_bytes: 100 * 1024 * 1024,
            max_inflated_bytes: 1024 * 1024 * 1024,
        }
    }
}

/// Result of an accepted pre-scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrescanReport {
    /// Entry count from the pack header.
    pub object_count: u32,
    /// Sum checked against [`PrescanLimits::max_inflated_bytes`].
    pub declared_total: u64,
    /// Distinct base OIDs (lowercase hex) of every `REF_DELTA` entry, sorted.
    pub ref_delta_bases: Vec<String>,
    /// Pack length in bytes, including the trailing checksum.
    pub pack_bytes: u64,
}

fn malformed(detail: impl Into<String>) -> ScanError {
    ScanError::reject(RuleCode::MalformedPack, detail)
}

/// Streams the pack from `reader` entry by entry and enforces spec rule 8.
///
/// `reader` must be positioned at the `PACK` signature (for a bundle, directly after
/// [`crate::bundle::parse_header`]) and the pack must extend to the end of the stream.
pub fn prescan<R: BufRead>(
    reader: &mut R,
    format: ObjectFormat,
    limits: &PrescanLimits,
) -> Result<PrescanReport, ScanError> {
    Scanner {
        reader,
        format,
        limits: *limits,
        offset: 0,
        declared_total: 0,
        scratch: vec![0; SCRATCH_BYTES],
    }
    .run()
}

struct Scanner<'r, R> {
    reader: &'r mut R,
    format: ObjectFormat,
    limits: PrescanLimits,
    offset: u64,
    declared_total: u64,
    scratch: Vec<u8>,
}

impl<R: BufRead> Scanner<'_, R> {
    fn run(mut self) -> Result<PrescanReport, ScanError> {
        let mut word = [0u8; 4];
        self.read_exact(&mut word)?;
        if &word != b"PACK" {
            return Err(malformed("missing PACK signature"));
        }
        self.read_exact(&mut word)?;
        let version = u32::from_be_bytes(word);
        if version != 2 && version != 3 {
            return Err(malformed(format!("unsupported pack version {version}")));
        }
        self.read_exact(&mut word)?;
        let object_count = u32::from_be_bytes(word);
        if u64::from(object_count) > self.limits.max_objects {
            return Err(ScanError::reject(
                RuleCode::TooManyObjects,
                format!(
                    "pack declares {object_count} objects, limit {}",
                    self.limits.max_objects
                ),
            ));
        }

        let mut bases = BTreeSet::new();
        let mut oid = vec![0u8; oid_len(self.format)];
        for _ in 0..object_count {
            let entry_offset = self.offset;
            let (kind, size) = self.read_entry_header()?;
            if !(OBJ_COMMIT..=OBJ_TAG).contains(&kind)
                && kind != OBJ_OFS_DELTA
                && kind != OBJ_REF_DELTA
            {
                return Err(malformed(format!("invalid object type {kind}")));
            }
            self.charge(size, "object")?;
            match kind {
                OBJ_OFS_DELTA => {
                    let distance = self.read_ofs_distance()?;
                    if distance == 0 || distance > entry_offset - PACK_HEADER_BYTES {
                        return Err(malformed("OFS_DELTA base offset outside the pack"));
                    }
                }
                OBJ_REF_DELTA => {
                    self.read_exact(&mut oid)?;
                    bases.insert(oid.iter().map(|b| format!("{b:02x}")).collect::<String>());
                }
                _ => {}
            }
            let is_delta = kind == OBJ_OFS_DELTA || kind == OBJ_REF_DELTA;
            self.inflate(size, is_delta)?;
        }

        let mut trailer = vec![0u8; oid_len(self.format)];
        self.read_exact(&mut trailer)?;
        if !self.reader.fill_buf().map_err(ScanError::Io)?.is_empty() {
            return Err(malformed("data after the pack trailer"));
        }

        Ok(PrescanReport {
            object_count,
            declared_total: self.declared_total,
            ref_delta_bases: bases.into_iter().collect(),
            pack_bytes: self.offset,
        })
    }

    /// Checks one declared size against the per-object cap and adds it to the declared total.
    fn charge(&mut self, size: u64, what: &str) -> Result<(), ScanError> {
        if size > self.limits.max_blob_bytes {
            return Err(ScanError::reject(
                RuleCode::OversizedObject,
                format!(
                    "{what} declares {size} bytes, limit {}",
                    self.limits.max_blob_bytes
                ),
            ));
        }
        self.declared_total = self.declared_total.saturating_add(size);
        if self.declared_total > self.limits.max_inflated_bytes {
            return Err(ScanError::reject(
                RuleCode::OversizedObject,
                format!(
                    "declared total exceeds {} bytes",
                    self.limits.max_inflated_bytes
                ),
            ));
        }
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8, ScanError> {
        let mut byte = [0u8; 1];
        self.read_exact(&mut byte)?;
        Ok(byte[0])
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), ScanError> {
        let mut filled = 0;
        while filled < buf.len() {
            let available = self.reader.fill_buf().map_err(ScanError::Io)?;
            if available.is_empty() {
                return Err(malformed("pack is truncated"));
            }
            let n = available.len().min(buf.len() - filled);
            buf[filled..filled + n].copy_from_slice(&available[..n]);
            self.reader.consume(n);
            self.offset += n as u64;
            filled += n;
        }
        Ok(())
    }

    /// Type and size varint: 3 type bits and 4 size bits, then 7 size bits per byte.
    fn read_entry_header(&mut self) -> Result<(u8, u64), ScanError> {
        let mut byte = self.read_u8()?;
        let kind = (byte >> 4) & 0x7;
        let mut size = u64::from(byte & 0x0f);
        let mut shift = 4u32;
        while byte & 0x80 != 0 {
            byte = self.read_u8()?;
            let part = u64::from(byte & 0x7f);
            if shift >= 64 || (part << shift) >> shift != part {
                return Err(malformed("entry size overflows"));
            }
            size |= part << shift;
            shift += 7;
        }
        Ok((kind, size))
    }

    /// OFS_DELTA negative offset: big-endian base-128 with an implicit +1 per continuation.
    fn read_ofs_distance(&mut self) -> Result<u64, ScanError> {
        let mut byte = self.read_u8()?;
        let mut distance = u64::from(byte & 0x7f);
        while byte & 0x80 != 0 {
            byte = self.read_u8()?;
            distance = distance
                .checked_add(1)
                .and_then(|d| d.checked_mul(128))
                .ok_or_else(|| malformed("OFS_DELTA offset overflows"))?
                | u64::from(byte & 0x7f);
        }
        Ok(distance)
    }

    /// Inflates one zlib stream, discarding the output, and requires it to produce exactly
    /// `size` bytes. For a delta, the declared result size is read from the delta header and
    /// charged as soon as it is available.
    fn inflate(&mut self, size: u64, is_delta: bool) -> Result<(), ScanError> {
        let mut z = Decompress::new(true);
        let mut delta_header: Vec<u8> = Vec::new();
        let mut delta_header_done = !is_delta;
        loop {
            // Never let the stream produce more than one byte past its declared size.
            let room = (size - z.total_out() + 1).min(SCRATCH_BYTES as u64) as usize;
            let (used, produced, status, at_eof) = {
                let input = self.reader.fill_buf().map_err(ScanError::Io)?;
                let (in_before, out_before) = (z.total_in(), z.total_out());
                let status = z
                    .decompress(input, &mut self.scratch[..room], FlushDecompress::None)
                    .map_err(|_| malformed("corrupt zlib stream"))?;
                (
                    (z.total_in() - in_before) as usize,
                    (z.total_out() - out_before) as usize,
                    status,
                    input.is_empty(),
                )
            };
            self.reader.consume(used);
            self.offset += used as u64;
            if z.total_out() > size {
                return Err(malformed(format!(
                    "zlib stream inflates past its declared {size} bytes"
                )));
            }
            if !delta_header_done && produced > 0 {
                let take = produced.min(MAX_DELTA_HEADER_BYTES - delta_header.len());
                delta_header.extend_from_slice(&self.scratch[..take]);
                match delta_sizes(&delta_header) {
                    Some(Ok(result)) => {
                        self.charge(result, "delta result")?;
                        delta_header_done = true;
                    }
                    Some(Err(())) => return Err(malformed("delta header overflows")),
                    None if delta_header.len() == MAX_DELTA_HEADER_BYTES => {
                        return Err(malformed("delta header too long"));
                    }
                    None => {}
                }
            }
            if status == Status::StreamEnd {
                break;
            }
            if used == 0 && produced == 0 {
                return Err(malformed(if at_eof {
                    "pack is truncated inside a zlib stream"
                } else {
                    "zlib stream makes no progress"
                }));
            }
        }
        if z.total_out() != size {
            return Err(malformed(format!(
                "zlib stream inflates to {} bytes, declared {size}",
                z.total_out()
            )));
        }
        if !delta_header_done {
            return Err(malformed("delta is shorter than its header"));
        }
        Ok(())
    }
}

/// Parses the delta header (source size, result size). `None` means more bytes are needed.
fn delta_sizes(bytes: &[u8]) -> Option<Result<u64, ()>> {
    let mut pos = 0;
    let mut values = [0u64; 2];
    for value in &mut values {
        let mut shift = 0u32;
        loop {
            let byte = *bytes.get(pos)?;
            pos += 1;
            let part = u64::from(byte & 0x7f);
            if shift >= 64 || (part << shift) >> shift != part {
                return Some(Err(()));
            }
            *value |= part << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
    }
    Some(Ok(values[1]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::parse_header;
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::io::Write;

    const OBJ_BLOB: u8 = 3;

    fn zlib(data: &[u8]) -> Vec<u8> {
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    fn entry_header(kind: u8, mut size: u64) -> Vec<u8> {
        let mut out = vec![(kind << 4) | (size & 0x0f) as u8];
        size >>= 4;
        while size != 0 {
            *out.last_mut().unwrap() |= 0x80;
            out.push((size & 0x7f) as u8);
            size >>= 7;
        }
        out
    }

    fn varint(mut value: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return out;
            }
            out.push(byte | 0x80);
        }
    }

    fn ofs_encode(mut distance: u64) -> Vec<u8> {
        let mut out = vec![(distance & 0x7f) as u8];
        distance >>= 7;
        while distance != 0 {
            distance -= 1;
            out.insert(0, 0x80 | (distance & 0x7f) as u8);
            distance >>= 7;
        }
        out
    }

    /// Entry whose declared size matches its content.
    fn object(kind: u8, data: &[u8]) -> Vec<u8> {
        let mut out = entry_header(kind, data.len() as u64);
        out.extend(zlib(data));
        out
    }

    fn delta_data(source: u64, result: u64, body: &[u8]) -> Vec<u8> {
        let mut out = varint(source);
        out.extend(varint(result));
        out.extend_from_slice(body);
        out
    }

    fn ref_delta(base: &[u8], data: &[u8]) -> Vec<u8> {
        let mut out = entry_header(OBJ_REF_DELTA, data.len() as u64);
        out.extend_from_slice(base);
        out.extend(zlib(data));
        out
    }

    fn pack_with_count(format: ObjectFormat, count: u32, entries: &[Vec<u8>]) -> Vec<u8> {
        let mut out = b"PACK".to_vec();
        out.extend(2u32.to_be_bytes());
        out.extend(count.to_be_bytes());
        for entry in entries {
            out.extend_from_slice(entry);
        }
        out.extend(vec![0xee; oid_len(format)]);
        out
    }

    fn pack(format: ObjectFormat, entries: &[Vec<u8>]) -> Vec<u8> {
        pack_with_count(format, entries.len() as u32, entries)
    }

    fn scan(
        bytes: &[u8],
        format: ObjectFormat,
        limits: &PrescanLimits,
    ) -> Result<PrescanReport, ScanError> {
        prescan(&mut &bytes[..], format, limits)
    }

    fn code(bytes: &[u8], format: ObjectFormat, limits: &PrescanLimits) -> RuleCode {
        scan(bytes, format, limits)
            .expect_err("pack must be rejected")
            .code()
            .expect("rejection, not I/O")
    }

    fn sha1() -> ObjectFormat {
        ObjectFormat::Sha1
    }

    #[test]
    fn accepts_well_formed_packs_and_reports_every_ref_delta_base() {
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let n = oid_len(format);
            let base_a = vec![0xab; n];
            let base_b = vec![0x01; n];
            let mut entries = vec![
                object(OBJ_BLOB, b"hello world\n"),
                object(OBJ_COMMIT, b"tree x\n\nmsg\n"),
                ref_delta(&base_a, &delta_data(12, 4, b"\x04abcd")),
                ref_delta(&base_b, &delta_data(12, 2, b"\x02hi")),
                ref_delta(&base_a, &delta_data(12, 2, b"\x02yo")),
            ];
            // OFS_DELTA against the first entry: distance is every byte written since it.
            let distance: usize = entries.iter().map(Vec::len).sum();
            let mut ofs = entry_header(OBJ_OFS_DELTA, 3);
            ofs.extend(ofs_encode(distance as u64));
            ofs.extend(zlib(&delta_data(12, 5, b"\x05")));
            entries.push(ofs);
            entries.push(object(OBJ_BLOB, b""));
            let bytes = pack(format, &entries);
            let report = scan(&bytes, format, &PrescanLimits::default()).unwrap();
            assert_eq!(report.object_count, entries.len() as u32);
            assert_eq!(report.pack_bytes, bytes.len() as u64);
            let mut expected = vec!["01".repeat(n), "ab".repeat(n)];
            expected.sort();
            assert_eq!(report.ref_delta_bases, expected);
            // 12 + 12 + (7 + 4) + (5 + 2) + (5 + 2) + (3 + 5) + 0.
            assert_eq!(report.declared_total, 57);
        }
    }

    #[test]
    fn scans_the_pack_after_a_parsed_bundle_header() {
        let tip = "b".repeat(40);
        let mut bytes = format!(
            "# v2 git bundle\n-{} subject\n{tip} refs/heads/t\n\n",
            "a".repeat(40)
        )
        .into_bytes();
        bytes.extend(pack(sha1(), &[object(OBJ_BLOB, b"x")]));
        let mut reader = std::io::BufReader::with_capacity(7, &bytes[..]);
        let header = parse_header(&mut reader, sha1(), "t").unwrap();
        assert_eq!(header.tip, tip);
        let report = prescan(&mut reader, sha1(), &PrescanLimits::default()).unwrap();
        assert_eq!(report.object_count, 1);
        assert_eq!(header.pack_offset + report.pack_bytes, bytes.len() as u64);
    }

    #[test]
    fn large_streams_inflate_through_a_bounded_buffer() {
        // 16 MiB of zeros compresses to a few KiB and inflates through the fixed scratch buffer.
        let data = vec![0u8; 16 * 1024 * 1024];
        let bytes = pack(sha1(), &[object(OBJ_BLOB, &data)]);
        assert!(bytes.len() < 64 * 1024);
        let report = scan(&bytes, sha1(), &PrescanLimits::default()).unwrap();
        assert_eq!(report.declared_total, data.len() as u64);
        // A tiny reader buffer exercises zlib streams split across many refills.
        let mut reader = std::io::BufReader::with_capacity(3, &bytes[..]);
        assert!(prescan(&mut reader, sha1(), &PrescanLimits::default()).is_ok());
    }

    #[test]
    fn small_delta_declaring_a_huge_result_is_oversized() {
        for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
            let data = delta_data(100, 4 << 30, &vec![0x7f; 4096]);
            let bytes = pack(format, &[ref_delta(&vec![1; oid_len(format)], &data)]);
            assert!(bytes.len() < 8 * 1024);
            assert_eq!(
                code(&bytes, format, &PrescanLimits::default()),
                RuleCode::OversizedObject
            );
        }
    }

    #[test]
    fn declared_object_size_over_cap_is_oversized() {
        let limits = PrescanLimits {
            max_blob_bytes: 10,
            ..PrescanLimits::default()
        };
        let bytes = pack(sha1(), &[object(OBJ_BLOB, &[7; 11])]);
        assert_eq!(code(&bytes, sha1(), &limits), RuleCode::OversizedObject);
        // A header that declares a huge size is refused before any inflation.
        let mut entry = entry_header(OBJ_BLOB, 1 << 40);
        entry.extend(zlib(b"x"));
        let bytes = pack(sha1(), &[entry]);
        assert_eq!(
            code(&bytes, sha1(), &PrescanLimits::default()),
            RuleCode::OversizedObject
        );
    }

    #[test]
    fn declared_total_over_cap_is_rejected() {
        let limits = PrescanLimits {
            max_inflated_bytes: 100,
            ..PrescanLimits::default()
        };
        let one = object(OBJ_BLOB, &[1; 60]);
        assert!(scan(&pack(sha1(), std::slice::from_ref(&one)), sha1(), &limits).is_ok());
        let bytes = pack(sha1(), &[one.clone(), one]);
        assert_eq!(code(&bytes, sha1(), &limits), RuleCode::OversizedObject);
    }

    #[test]
    fn too_many_objects() {
        let limits = PrescanLimits {
            max_objects: 2,
            ..PrescanLimits::default()
        };
        let blob = object(OBJ_BLOB, b"x");
        assert!(scan(
            &pack(sha1(), &[blob.clone(), blob.clone()]),
            sha1(),
            &limits
        )
        .is_ok());
        let bytes = pack(sha1(), &[blob.clone(), blob.clone(), blob]);
        assert_eq!(code(&bytes, sha1(), &limits), RuleCode::TooManyObjects);
        // Refused from the header count alone.
        let bytes = pack_with_count(sha1(), u32::MAX, &[]);
        assert_eq!(
            code(&bytes, sha1(), &PrescanLimits::default()),
            RuleCode::TooManyObjects
        );
    }

    #[test]
    fn inflating_past_or_short_of_declared_size_is_malformed() {
        let mut longer = entry_header(OBJ_BLOB, 5);
        longer.extend(zlib(&[0u8; 1 << 20]));
        assert_eq!(
            code(&pack(sha1(), &[longer]), sha1(), &PrescanLimits::default()),
            RuleCode::MalformedPack
        );
        let mut shorter = entry_header(OBJ_BLOB, 10);
        shorter.extend(zlib(b"12345"));
        assert_eq!(
            code(&pack(sha1(), &[shorter]), sha1(), &PrescanLimits::default()),
            RuleCode::MalformedPack
        );
    }

    #[test]
    fn malformed_entries_and_trailers() {
        let limits = PrescanLimits::default();
        let good = pack(
            sha1(),
            &[object(OBJ_BLOB, b"hello"), object(OBJ_BLOB, b"world")],
        );
        assert!(scan(&good, sha1(), &limits).is_ok());

        let mut cases: Vec<(&str, Vec<u8>)> = Vec::new();
        // Truncated anywhere: header, entry header, zlib stream, trailer.
        for cut in [0, 3, 11, 12, 14, good.len() - 25, good.len() - 1] {
            cases.push(("truncated", good[..cut].to_vec()));
        }
        // Trailing bytes after the trailer.
        let mut extra = good.clone();
        extra.push(0);
        cases.push(("trailing data", extra));
        let mut bad_magic = good.clone();
        bad_magic[0] = b'K';
        cases.push(("magic", bad_magic));
        let mut bad_version = good.clone();
        bad_version[7] = 4;
        cases.push(("version", bad_version));
        for kind in [0u8, 5] {
            cases.push(("type", pack(sha1(), &[object(kind, b"x")])));
        }
        let mut corrupt = entry_header(OBJ_BLOB, 5);
        corrupt.extend_from_slice(b"\x78\x9cgarbage-not-deflate");
        cases.push(("corrupt zlib", pack(sha1(), &[corrupt])));
        let mut overflow = vec![0xb0];
        overflow.extend(vec![0xff; 9]);
        overflow.push(0x7f);
        cases.push(("size overflow", pack(sha1(), &[overflow])));
        let mut far = entry_header(OBJ_OFS_DELTA, 3);
        far.extend(ofs_encode(1));
        far.extend(zlib(&delta_data(1, 1, b"\x01")));
        cases.push(("ofs before pack start", pack(sha1(), &[far])));
        let mut zero = object(OBJ_BLOB, b"x");
        zero.extend(entry_header(OBJ_OFS_DELTA, 3));
        zero.extend(ofs_encode(0));
        zero.extend(zlib(&delta_data(1, 1, b"\x01")));
        cases.push(("ofs zero", pack_with_count(sha1(), 2, &[zero])));
        cases.push((
            "delta shorter than header",
            pack(sha1(), &[ref_delta(&[1; 20], b"\x05")]),
        ));
        cases.push((
            "delta header overflow",
            pack(sha1(), &[ref_delta(&[1; 20], &[0xff; 20])]),
        ));
        cases.push(("truncated ref base", {
            let mut p = b"PACK\0\0\0\x02\0\0\0\x01".to_vec();
            p.extend(entry_header(OBJ_REF_DELTA, 3));
            p.extend([1; 10]);
            p
        }));

        for (name, bytes) in cases {
            assert_eq!(
                code(&bytes, sha1(), &limits),
                RuleCode::MalformedPack,
                "{name}"
            );
        }
        // A SHA-1 pack read as SHA-256 has a short trailer.
        assert_eq!(
            code(&good, ObjectFormat::Sha256, &limits),
            RuleCode::MalformedPack
        );
    }
}
