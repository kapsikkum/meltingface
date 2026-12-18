//! Small helpers shared by the dispatcher and handlers: percent-decoding for
//! URL segments, query-string parsing, and ISO-8601 timestamps.

/// Decode `%XX` escapes in one path segment or query value.
///
/// Invalid escapes and invalid UTF-8 are kept lossily rather than rejected:
/// repo ids are validated later, and a mangled revision simply resolves to
/// `RevisionNotFound`.
pub fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let (Some(high), Some(low)) = (hex(bytes[index + 1]), hex(bytes[index + 2])) {
                out.push(high * 16 + low);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Decode a `/`-separated file path, segment by segment.
pub fn decode_path(segments: &[&str]) -> String {
    segments
        .iter()
        .map(|segment| percent_decode(segment))
        .collect::<Vec<_>>()
        .join("/")
}

/// Parsed query string pairs, decoded.
pub fn query_pairs(query: Option<&str>) -> Vec<(String, String)> {
    let Some(query) = query else {
        return Vec::new();
    };
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((key, value)) => (percent_decode(key), percent_decode(value)),
            None => (percent_decode(pair), String::new()),
        })
        .collect()
}

/// All values for `key`, in order.
pub fn query_values<'a>(pairs: &'a [(String, String)], key: &str) -> Vec<&'a str> {
    pairs
        .iter()
        .filter(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
        .collect()
}

/// First value for `key`.
pub fn query_value<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

/// HF booleans arrive as `true`, `True` (requests) or `1`.
pub fn truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes" | "on"
    )
}

/// Decode standard or URL-safe base64, ignoring whitespace and tolerating a
/// missing pad.
///
/// `huggingface_hub` sends file contents base64-encoded (`encoding: "base64"`)
/// and preupload samples as the base64 of the first 512 bytes. `None` means the
/// input is not valid base64; the caller turns that into a `400`.
pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4 + 3);
    let mut accumulator: u32 = 0;
    let mut bits: u32 = 0;
    let mut padding = 0usize;
    let mut data = 0usize;

    for byte in input.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => {
                padding += 1;
                continue;
            }
            b' ' | b'\t' | b'\n' | b'\r' => continue,
            _ => return None,
        };
        // Data after padding is malformed.
        if padding > 0 {
            return None;
        }
        data += 1;
        accumulator = (accumulator << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((accumulator >> bits) as u8);
            accumulator &= if bits == 0 { 0 } else { (1 << bits) - 1 };
        }
    }

    // A padded stream is a whole number of 4-character groups; at most two
    // padding characters are legal. A single trailing character (6 bits) cannot
    // encode a byte, and the leftover bits of a valid stream are always zero.
    if padding > 2 || (padding > 0 && (data + padding) % 4 != 0) {
        return None;
    }
    if bits >= 6 || accumulator != 0 {
        return None;
    }
    Some(out)
}

/// Format unix seconds as the `2026-01-01T00:00:00.000Z` shape HF returns.
pub fn iso8601(seconds: i64) -> String {
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3600;
    let minute = (seconds_of_day % 3600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000Z")
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 → `(y, m, d)`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era.div_euclid(1460) + day_of_era.div_euclid(36_524)
        - day_of_era.div_euclid(146_096))
        / 365;
    let year = year_of_era + era * 400;
    let day_of_year =
        day_of_era - (365 * year_of_era + year_of_era.div_euclid(4) - year_of_era.div_euclid(100));
    let mp = (5 * day_of_year + 2).div_euclid(153);
    let day = day_of_year - (153 * mp + 2).div_euclid(5) + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_percent_escapes() {
        assert_eq!(percent_decode("dev%2Ffeature"), "dev/feature");
        assert_eq!(percent_decode("refs%2Fpr%2F1"), "refs/pr/1");
        assert_eq!(percent_decode("a%20b.txt"), "a b.txt");
        assert_eq!(percent_decode("100%25"), "100%");
        assert_eq!(percent_decode("bad%zz"), "bad%zz");
        assert_eq!(percent_decode("bad%"), "bad%");
    }

    #[test]
    fn decodes_paths() {
        assert_eq!(
            decode_path(&["nested", "dir", "file.txt"]),
            "nested/dir/file.txt"
        );
        assert_eq!(decode_path(&["nested%2Fdir"]), "nested/dir");
    }

    #[test]
    fn parses_query() {
        let pairs = query_pairs(Some("blobs=true&expand=author&expand=createdAt"));
        assert_eq!(query_value(&pairs, "blobs"), Some("true"));
        assert_eq!(query_values(&pairs, "expand"), vec!["author", "createdAt"]);
        assert!(truthy("True"));
        assert!(truthy("1"));
        assert!(!truthy("false"));
    }

    #[test]
    fn decodes_base64() {
        assert_eq!(base64_decode("").expect("empty"), Vec::<u8>::new());
        assert_eq!(base64_decode("aGVsbG8=").expect("hello"), b"hello");
        // Missing padding, as huggingface_hub sometimes emits.
        assert_eq!(base64_decode("aGVsbG8").expect("hello"), b"hello");
        assert_eq!(base64_decode("aGVs bG8=\n").expect("whitespace"), b"hello");
        assert_eq!(base64_decode("AAEC").expect("binary"), vec![0, 1, 2]);
        // URL-safe alphabet.
        assert_eq!(
            base64_decode("--__").expect("url safe"),
            vec![0xfb, 0xef, 0xff]
        );
    }

    #[test]
    fn rejects_bad_base64() {
        for bad in ["!", "a", "aGVsbG8==", "a=b", "aGVsbG8*"] {
            assert!(base64_decode(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn formats_iso8601() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso8601(1_767_225_600), "2026-01-01T00:00:00.000Z");
        assert_eq!(iso8601(951_782_400), "2000-02-29T00:00:00.000Z");
    }
}
