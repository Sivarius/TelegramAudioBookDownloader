//! Channel reference parsing compatible with the legacy Python resolver.

use anyhow::{Result, bail};

/// Marked channel ids are encoded as `-100` followed by the raw channel id.
const MARKED_CHANNEL_BASE: i64 = 1_000_000_000_000;

/// Hosts that Telegram uses for public channel links.
const TELEGRAM_HOSTS: [&str; 3] = ["t.me", "telegram.me", "telegram.dog"];

/// Normalized channel reference parsed from user configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelRef {
    /// Marked Telegram peer id (for example `-1001234567890`).
    Id(i64),
    /// Public username without the leading `@`.
    Username(String),
    /// Invite link hash from `t.me/+hash` or `t.me/joinchat/hash`.
    InviteHash(String),
}

/// Parse a channel reference.
///
/// Accepts numeric ids (`-100…`), `@username`, bare usernames, and `t.me` /
/// `telegram.me` links (including private `t.me/c/<raw_id>` and invite links).
/// Error messages match the legacy resolver.
pub fn parse_channel_ref(channel_ref: &str) -> Result<ChannelRef> {
    let raw = channel_ref.trim();
    if raw.is_empty() {
        bail!("CHANNEL_ID is empty.");
    }

    if let Some(path) = extract_telegram_link_path(raw) {
        return parse_link_path(raw, path);
    }

    if let Ok(id) = raw.parse::<i64>() {
        return Ok(ChannelRef::Id(id));
    }

    let username = raw.strip_prefix('@').unwrap_or(raw);
    if is_valid_username(username) {
        return Ok(ChannelRef::Username(username.to_string()));
    }

    bail!(
        "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
    );
}

/// Return the path portion of a Telegram link, if `raw` is one.
fn extract_telegram_link_path(raw: &str) -> Option<&str> {
    if let Some((scheme, rest)) = raw.split_once("://") {
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return None;
        }
        return host_and_path(rest).and_then(|(host, path)| {
            if is_telegram_host(host) {
                Some(path)
            } else {
                None
            }
        });
    }
    host_and_path(raw).and_then(|(host, path)| {
        if is_telegram_host(host) {
            Some(path)
        } else {
            None
        }
    })
}

/// Split `host/path...` into `(host, path)`.
fn host_and_path(raw: &str) -> Option<(&str, &str)> {
    let split = raw.find(['/', '?', '#', ':']);
    let (host, path) = match split {
        Some(idx) if raw.as_bytes()[idx] == b'/' => (&raw[..idx], &raw[idx + 1..]),
        Some(idx) if raw.as_bytes()[idx] == b':' => {
            // Reject explicit ports; Telegram links never carry one.
            return None;
        }
        Some(idx) => (&raw[..idx], ""),
        None => (raw, ""),
    };
    if host.is_empty() {
        return None;
    }
    Some((host, path))
}

fn is_telegram_host(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    let host = lower.strip_prefix("www.").unwrap_or(lower.as_str());
    TELEGRAM_HOSTS.contains(&host)
}

fn parse_link_path(raw: &str, path: &str) -> Result<ChannelRef> {
    let path = path.split(['?', '#']).next().unwrap_or("");
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let Some(first) = segments.first().copied() else {
        bail!(
            "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
        );
    };

    match first {
        "c" => {
            let Some(raw_id) = segments.get(1).and_then(|s| s.parse::<i64>().ok()) else {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            };
            if raw_id < 0 {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            }
            let Some(marked) = MARKED_CHANNEL_BASE.checked_add(raw_id).map(|value| -value) else {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            };
            Ok(ChannelRef::Id(marked))
        }
        "joinchat" => {
            let Some(hash) = segments.get(1).filter(|s| !s.is_empty()) else {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            };
            Ok(ChannelRef::InviteHash((*hash).to_string()))
        }
        _ if first.starts_with('+') => {
            let hash = &first[1..];
            if hash.is_empty() {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            }
            Ok(ChannelRef::InviteHash(hash.to_string()))
        }
        "s" => {
            let Some(username) = segments.get(1).copied().filter(|s| is_valid_username(s)) else {
                bail!(
                    "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
                );
            };
            Ok(ChannelRef::Username(username.to_string()))
        }
        username if is_valid_username(username) => Ok(ChannelRef::Username(username.to_string())),
        _ => bail!(
            "Cannot resolve channel '{raw}'. Try @username or ensure this chat is present in account dialogs."
        ),
    }
}

fn is_valid_username(name: &str) -> bool {
    if name.is_empty() || name.len() > 32 {
        return false;
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::{ChannelRef, parse_channel_ref};

    #[test]
    fn empty_reference_matches_legacy_error() {
        let err = parse_channel_ref("   ").unwrap_err().to_string();
        assert!(err.contains("CHANNEL_ID is empty."), "{err}");
    }

    #[test]
    fn numeric_marked_id_is_parsed() {
        assert_eq!(
            parse_channel_ref("-1001234567890").unwrap(),
            ChannelRef::Id(-1001234567890)
        );
        assert_eq!(
            parse_channel_ref(" -100123 ").unwrap(),
            ChannelRef::Id(-100123)
        );
    }

    #[test]
    fn at_username_strips_prefix() {
        assert_eq!(
            parse_channel_ref("@audio_books").unwrap(),
            ChannelRef::Username("audio_books".into())
        );
        assert_eq!(
            parse_channel_ref("  @AudioBooks  ").unwrap(),
            ChannelRef::Username("AudioBooks".into())
        );
    }

    #[test]
    fn bare_username_is_accepted() {
        assert_eq!(
            parse_channel_ref("audio_books").unwrap(),
            ChannelRef::Username("audio_books".into())
        );
    }

    #[test]
    fn t_me_username_links_are_parsed() {
        for link in [
            "t.me/audio_books",
            "https://t.me/audio_books",
            "http://t.me/audio_books",
            "https://www.t.me/audio_books/",
            "https://t.me/audio_books/123",
            "https://t.me/audio_books?single",
            "https://telegram.me/audio_books",
            "https://t.me/s/audio_books",
        ] {
            assert_eq!(
                parse_channel_ref(link).unwrap(),
                ChannelRef::Username("audio_books".into()),
                "link: {link}"
            );
        }
    }

    #[test]
    fn t_me_private_channel_link_becomes_marked_id() {
        assert_eq!(
            parse_channel_ref("https://t.me/c/1234567890/42").unwrap(),
            ChannelRef::Id(-1001234567890)
        );
        assert_eq!(
            parse_channel_ref("t.me/c/1234567890").unwrap(),
            ChannelRef::Id(-1001234567890)
        );
    }

    #[test]
    fn t_me_invite_links_become_invite_hash() {
        assert_eq!(
            parse_channel_ref("https://t.me/+AbCdEf123").unwrap(),
            ChannelRef::InviteHash("AbCdEf123".into())
        );
        assert_eq!(
            parse_channel_ref("https://t.me/joinchat/AbCdEf123").unwrap(),
            ChannelRef::InviteHash("AbCdEf123".into())
        );
    }

    #[test]
    fn invalid_references_are_rejected() {
        for bad in [
            "@",
            "t.me/",
            "https://t.me/",
            "https://example.com/audio_books",
            "audio books",
            "-100abc",
            "t.me/c/notanumber",
            "t.me/+",
        ] {
            assert!(parse_channel_ref(bad).is_err(), "expected error for {bad}");
        }
    }
}
