//! Telegram API credentials: explicit overrides win, otherwise the built-in
//! maintainer-owned app credentials compiled into the binary are used.
//!
//! The built-in values are the maintainer's own app registered once at
//! `my.telegram.org` (see `docs/adr/0002-grammers-and-qr-login.md`). Until those
//! values are committed here, they are read at compile time from
//! `TGAB_BUILTIN_API_ID` / `TGAB_BUILTIN_API_HASH`; when neither is set and the
//! caller passes no override, resolution fails with a clear message.

/// Error returned when no usable API credentials were supplied or compiled in.
pub const MISSING_CREDENTIALS_ERROR: &str = "built-in Telegram app credentials not configured";

const fn parse_api_id(raw: &str) -> Option<i32> {
    let bytes = raw.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut value: i64 = 0;
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte < b'0' || byte > b'9' {
            return None;
        }
        value = value * 10 + (byte - b'0') as i64;
        if value > i32::MAX as i64 {
            return None;
        }
        i += 1;
    }
    if value == 0 {
        return None;
    }
    Some(value as i32)
}

const fn non_empty(value: Option<&str>) -> Option<&str> {
    match value {
        Some(v) if !v.is_empty() => Some(v),
        _ => None,
    }
}

const COMPILED_API_ID: Option<i32> = match option_env!("TGAB_BUILTIN_API_ID") {
    Some(raw) => parse_api_id(raw),
    None => None,
};

const COMPILED_API_HASH: Option<&str> = non_empty(option_env!("TGAB_BUILTIN_API_HASH"));

/// Built-in Telegram app id; `0` when not configured at compile time.
pub const BUILTIN_API_ID: i32 = match COMPILED_API_ID {
    Some(id) => id,
    None => 0,
};

/// Built-in Telegram app hash; empty when not configured at compile time.
pub const BUILTIN_API_HASH: &str = match COMPILED_API_HASH {
    Some(hash) => hash,
    None => "",
};

fn resolve_with(
    api_id: Option<i32>,
    api_hash: Option<&str>,
    builtin_id: Option<i32>,
    builtin_hash: Option<&str>,
) -> Result<(i32, String), &'static str> {
    let id = api_id
        .or(builtin_id.filter(|id| *id > 0))
        .ok_or(MISSING_CREDENTIALS_ERROR)?;
    let hash = api_hash
        .filter(|hash| !hash.is_empty())
        .or(builtin_hash.filter(|hash| !hash.is_empty()))
        .ok_or(MISSING_CREDENTIALS_ERROR)?;
    Ok((id, hash.to_string()))
}

/// Resolve credentials from optional overrides with the built-in app as fallback.
///
/// Returns `Err(MISSING_CREDENTIALS_ERROR)` when neither source provides both
/// `api_id` and `api_hash`.
pub fn try_resolve(
    api_id: Option<i32>,
    api_hash: Option<&str>,
) -> Result<(i32, String), &'static str> {
    resolve_with(api_id, api_hash, COMPILED_API_ID, COMPILED_API_HASH)
}

/// Like [`try_resolve`], but panics with a clear message if credentials are missing.
///
/// # Panics
///
/// Panics with `"built-in Telegram app credentials not configured"` when no
/// override is given and the built-in credentials were not compiled in.
pub fn resolve(api_id: Option<i32>, api_hash: Option<&str>) -> (i32, String) {
    try_resolve(api_id, api_hash).unwrap_or_else(|err| panic!("{err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overrides_take_precedence_over_builtin() {
        let resolved = resolve_with(
            Some(12345),
            Some("override-hash"),
            Some(42),
            Some("builtin-hash"),
        );
        assert_eq!(resolved, Ok((12345, "override-hash".to_string())));
    }

    #[test]
    fn falls_back_to_builtin_when_overrides_absent() {
        let resolved = resolve_with(None, None, Some(42), Some("builtin-hash"));
        assert_eq!(resolved, Ok((42, "builtin-hash".to_string())));
    }

    #[test]
    fn falls_back_per_field() {
        let resolved = resolve_with(None, Some("override-hash"), Some(42), Some("builtin-hash"));
        assert_eq!(resolved, Ok((42, "override-hash".to_string())));
    }

    #[test]
    fn missing_builtin_credentials_fail_clearly() {
        assert_eq!(
            resolve_with(None, None, None, None),
            Err("built-in Telegram app credentials not configured")
        );
        assert_eq!(
            resolve_with(None, None, Some(42), None),
            Err("built-in Telegram app credentials not configured")
        );
    }

    #[test]
    fn compile_time_parse_rejects_invalid_ids() {
        assert_eq!(parse_api_id("12345"), Some(12345));
        assert_eq!(parse_api_id("0"), None);
        assert_eq!(parse_api_id(""), None);
        assert_eq!(parse_api_id("-5"), None);
        assert_eq!(parse_api_id("12a"), None);
        assert_eq!(parse_api_id("99999999999"), None);
    }

    #[test]
    fn public_resolve_uses_override_without_builtin() {
        let (id, hash) = resolve(Some(7), Some("h"));
        assert_eq!((id, hash.as_str()), (7, "h"));
    }

    #[test]
    fn try_resolve_reports_missing_builtin_when_unconfigured() {
        if COMPILED_API_ID.is_none() && COMPILED_API_HASH.is_none() {
            assert_eq!(try_resolve(None, None), Err(MISSING_CREDENTIALS_ERROR));
        }
    }
}
