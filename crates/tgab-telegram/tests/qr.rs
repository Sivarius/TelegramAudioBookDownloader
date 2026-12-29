use tgab_telegram::qr::{login_url, qr_svg};

#[test]
fn qr_login_url_uses_unpadded_urlsafe_base64() {
    // 0xfb 0xff 0x01 -> base64url without padding is "-_8B"
    assert_eq!(login_url(&[0xfb, 0xff, 0x01]), "tg://login?token=-_8B");
}

#[test]
fn qr_login_url_prefix_and_alphabet() {
    let bytes: Vec<u8> = (0u8..=255).collect();
    let url = login_url(&bytes);
    let token = url
        .strip_prefix("tg://login?token=")
        .expect("URL must start with tg://login?token=");
    assert!(!token.is_empty());
    assert!(!token.contains('+'));
    assert!(!token.contains('/'));
    assert!(!token.contains('='));
    assert!(
        token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    );
}

#[test]
fn qr_svg_renders_svg_with_path() {
    let svg = qr_svg("tg://login?token=abc").expect("SVG generation must succeed");
    assert!(
        svg.starts_with("<svg"),
        "unexpected prefix: {}",
        &svg[..svg.len().min(80)]
    );
    assert!(svg.contains("<path"));
}
