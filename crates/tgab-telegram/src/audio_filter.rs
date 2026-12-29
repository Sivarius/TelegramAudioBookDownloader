//! Audio-message predicate ported from the legacy Telegram client.

/// Lower-case audio file extensions accepted when a document's MIME type is
/// missing or generic.
const AUDIO_EXTENSIONS: &[&str] = &[
    "aac", "ac3", "aif", "aifc", "aiff", "alac", "amr", "ape", "caf", "dts", "eac3", "flac", "m4a",
    "m4b", "m4p", "m4r", "mid", "midi", "mka", "mp2", "mp3", "mpc", "oga", "ogg", "opus", "wav",
    "wave", "weba", "wma", "wv",
];

/// Everything the audio predicate needs to know about one Telegram message.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AudioFilterInput<'a> {
    /// Message has Telegram's `audio` attribute.
    pub has_audio: bool,
    /// Message carries a document with this MIME type.
    pub document_mime: Option<&'a str>,
    /// Document file name, when present.
    pub file_name: Option<&'a str>,
}

/// Decide whether a message should be treated as an audio file.
///
/// Mirrors the legacy `is_audio_message` predicate (Telegram audio attribute or
/// document MIME starting with `audio/`) and falls back to known audio file
/// extensions for documents whose MIME type is missing or generic.
pub fn is_audio_message(input: &AudioFilterInput<'_>) -> bool {
    if input.has_audio {
        return true;
    }
    if let Some(mime) = input.document_mime
        && mime.starts_with("audio/")
    {
        return true;
    }
    input.file_name.is_some_and(is_audio_file_name)
}

/// Whether `file_name` has a recognized audio extension.
pub fn is_audio_file_name(file_name: &str) -> bool {
    let Some((stem, ext)) = file_name.rsplit_once('.') else {
        return false;
    };
    if stem.is_empty() {
        return false;
    }
    let ext = ext.to_ascii_lowercase();
    AUDIO_EXTENSIONS.contains(&ext.as_str())
}

#[cfg(test)]
mod tests {
    use super::{AudioFilterInput, is_audio_message};

    #[test]
    fn audio_attribute_is_audio() {
        let input = AudioFilterInput {
            has_audio: true,
            ..Default::default()
        };
        assert!(is_audio_message(&input));
    }

    #[test]
    fn document_with_audio_mime_is_audio() {
        let input = AudioFilterInput {
            document_mime: Some("audio/mpeg"),
            file_name: Some("book.bin"),
            ..Default::default()
        };
        assert!(is_audio_message(&input));
    }

    #[test]
    fn document_with_non_audio_mime_and_extension_is_rejected() {
        let input = AudioFilterInput {
            document_mime: Some("application/pdf"),
            file_name: Some("book.pdf"),
            ..Default::default()
        };
        assert!(!is_audio_message(&input));
    }

    #[test]
    fn audio_filenames_are_recognized() {
        for name in ["book.mp3", "book.m4b", "book.M4B", "book.flac", "book.ogg"] {
            let input = AudioFilterInput {
                file_name: Some(name),
                ..Default::default()
            };
            assert!(is_audio_message(&input), "expected audio: {name}");
        }
        for name in ["book.pdf", "book.epub", "book.zip", "book", ".mp3"] {
            let input = AudioFilterInput {
                file_name: Some(name),
                ..Default::default()
            };
            assert!(!is_audio_message(&input), "expected non-audio: {name}");
        }
    }

    #[test]
    fn no_media_is_not_audio() {
        assert!(!is_audio_message(&AudioFilterInput::default()));
    }
}
