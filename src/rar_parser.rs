//! RAR5 & RAR4 binary header encoding, varint parsing, CRC32 verification, and encryption checks.

use crc32fast::Hasher;

#[derive(Debug, Clone)]
pub struct Rar5FileHeader {
    pub rel_name: String,
    pub file_flags: u64,
    pub unpacked_size: u64,
    pub expected_crc: Option<u32>,
    pub comp_method: u8,
    pub is_solid_file: bool,
    pub is_dir: bool,
    pub encrypted: bool,
    pub is_split: bool,
}

/// Encode a non-negative integer as a RAR5 variable-length integer.
pub fn encode_vint(mut val: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    loop {
        let b = (val & 0x7F) as u8;
        val >>= 7;
        if val != 0 {
            out.push(b | 0x80);
        } else {
            out.push(b);
            return out;
        }
    }
}

/// Wrap a RAR5 header body with its varint size and CRC32 checksum.
pub fn make_rar5_header(body: &[u8]) -> Vec<u8> {
    let size_raw = encode_vint(body.len() as u64);
    let mut hasher = Hasher::new();
    hasher.update(&size_raw);
    hasher.update(body);
    let crc = hasher.finalize();

    let mut out = Vec::with_capacity(4 + size_raw.len() + body.len());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&size_raw);
    out.extend_from_slice(body);
    out
}

pub fn main_hdr() -> Vec<u8> {
    make_rar5_header(b"\x01\x00\x00")
}

pub fn end_hdr() -> Vec<u8> {
    make_rar5_header(b"\x05\x00\x00")
}

/// Decode a RAR5 varint from a byte buffer starting at `off`, returning `(value, next_off)`.
pub fn read_vint_buf(buf: &[u8], mut off: usize) -> Result<(u64, usize), String> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    for _ in 0..10 {
        if off >= buf.len() {
            return Err("Truncated RAR5 header".to_string());
        }
        let b = buf[off];
        off += 1;
        result |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok((result, off));
        }
        shift += 7;
    }
    Err("Invalid RAR5 varint (exceeds 10 bytes)".to_string())
}

/// Inspect RAR5 extra area for encryption (`0x01`) or redirection/symlink (`0x04`) records.
pub fn inspect_rar5_extra(extra: &[u8]) -> (bool, bool) {
    let mut encrypted = false;
    let mut is_redir = false;
    let mut p = 0;
    let n = extra.len();
    while p < n {
        let Ok((rec_size, next_p)) = read_vint_buf(extra, p) else {
            break;
        };
        p = next_p;
        let rec_end = p.saturating_add(rec_size as usize);
        if rec_end > n {
            break;
        }
        if let Ok((rec_type, _)) = read_vint_buf(extra, p) {
            if rec_type == 0x01 {
                encrypted = true;
            } else if rec_type == 0x04 {
                is_redir = true;
            }
        }
        p = rec_end;
    }
    (encrypted, is_redir)
}

/// Check whether a RAR5 file header extra area contains an encryption record (`rec_type == 0x01`).
pub fn has_rar5_encryption(extra: &[u8]) -> bool {
    inspect_rar5_extra(extra).0
}

/// Validate a raw RAR5 header byte block against its embedded CRC32 checksum.
pub fn verify_rar5_raw_header(raw_hdr_bytes: &[u8]) -> bool {
    if raw_hdr_bytes.len() < 7 {
        return false;
    }
    let expected = u32::from_le_bytes([
        raw_hdr_bytes[0],
        raw_hdr_bytes[1],
        raw_hdr_bytes[2],
        raw_hdr_bytes[3],
    ]);
    let mut hasher = Hasher::new();
    hasher.update(&raw_hdr_bytes[4..]);
    hasher.finalize() == expected
}

/// Parse a RAR5 file header block (`type == 2`) from `body` buffer starting at `off`.
pub fn parse_rar5_file_header(
    body: &[u8],
    mut off: usize,
    hdr_flags: u64,
    extra_area: &[u8],
) -> Result<Rar5FileHeader, String> {
    let (file_flags, next) = read_vint_buf(body, off)?;
    off = next;
    let (unpacked_size, next) = read_vint_buf(body, off)?;
    off = next;
    let (_attrs, next) = read_vint_buf(body, off)?;
    off = next;

    if (file_flags & 0x0002) != 0 {
        if off + 4 > body.len() {
            return Err("Truncated RAR5 mtime".to_string());
        }
        off += 4;
    }

    let expected_crc = if (file_flags & 0x0004) != 0 {
        if off + 4 > body.len() {
            return Err("Truncated RAR5 file CRC".to_string());
        }
        let crc = u32::from_le_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        Some(crc)
    } else {
        None
    };

    let (comp_info, next) = read_vint_buf(body, off)?;
    off = next;
    let comp_method = ((comp_info >> 7) & 0x07) as u8;
    let is_solid_file = (comp_info & 0x40) != 0;

    let (_host_os, next) = read_vint_buf(body, off)?;
    off = next;
    let (name_len, next) = read_vint_buf(body, off)?;
    off = next;

    let name_len = name_len as usize;
    if off.saturating_add(name_len) > body.len() {
        return Err("Truncated RAR5 filename".to_string());
    }
    let rel_name = String::from_utf8_lossy(&body[off..off + name_len]).into_owned();

    Ok(Rar5FileHeader {
        rel_name,
        file_flags,
        unpacked_size,
        expected_crc,
        comp_method,
        is_solid_file,
        is_dir: (file_flags & 0x0001) != 0,
        encrypted: has_rar5_encryption(extra_area),
        is_split: (hdr_flags & 0x0008) != 0 || (hdr_flags & 0x0010) != 0,
    })
}
