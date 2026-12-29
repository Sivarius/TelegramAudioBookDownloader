//! Folder-name sanitization for downloaded channel directories.

const MAX_FOLDER_NAME_CHARS: usize = 120;
const DEFAULT_FOLDER_NAME: &str = "channel";

/// Replace runs of forbidden filename characters with `_`, collapse
/// whitespace, trim, fall back to `channel`, and truncate to 120 characters.
///
/// Port of the legacy Python `sanitize_folder_name`.
pub fn sanitize_folder_name(name: &str) -> String {
    let mut cleaned = String::with_capacity(name.len());
    let mut in_forbidden_run = false;
    for ch in name.chars() {
        if matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
            if !in_forbidden_run {
                cleaned.push('_');
                in_forbidden_run = true;
            }
        } else {
            in_forbidden_run = false;
            cleaned.push(ch);
        }
    }

    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    let chosen = if collapsed.is_empty() {
        DEFAULT_FOLDER_NAME.to_string()
    } else {
        collapsed
    };
    chosen.chars().take(MAX_FOLDER_NAME_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use super::sanitize_folder_name;

    #[test]
    fn normal_name_is_unchanged() {
        assert_eq!(sanitize_folder_name("My Channel"), "My Channel");
    }

    #[test]
    fn forbidden_chars_become_underscores() {
        assert_eq!(
            sanitize_folder_name("My <Channel>:\"/\\|?*"),
            "My _Channel_"
        );
    }

    #[test]
    fn multiple_spaces_collapse_to_one() {
        assert_eq!(sanitize_folder_name("A   B"), "A B");
    }

    #[test]
    fn empty_falls_back_to_channel() {
        assert_eq!(sanitize_folder_name(""), "channel");
    }

    #[test]
    fn whitespace_only_falls_back_to_channel() {
        assert_eq!(sanitize_folder_name("   \t\n"), "channel");
    }

    #[test]
    fn surrounding_whitespace_is_trimmed() {
        assert_eq!(sanitize_folder_name("  My Channel  "), "My Channel");
    }

    #[test]
    fn adjacent_forbidden_chars_collapse_to_one_underscore() {
        assert_eq!(sanitize_folder_name("a<>:\"/\\|?*b"), "a_b");
    }

    #[test]
    fn too_long_name_is_truncated_to_120_chars() {
        let long_name = "A".repeat(200);
        assert_eq!(sanitize_folder_name(&long_name).chars().count(), 120);
        assert_eq!(sanitize_folder_name(&long_name), "A".repeat(120));
    }

    #[test]
    fn truncation_counts_characters_not_bytes() {
        let long_cyrillic = "Ж".repeat(200);
        let result = sanitize_folder_name(&long_cyrillic);
        assert_eq!(result.chars().count(), 120);
        assert_eq!(result, "Ж".repeat(120));
    }
}
