//! QR login token URL and SVG rendering helpers.

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use qrcode::QrCode;
use qrcode::render::Renderer;
use qrcode::render::svg;

/// XML declaration emitted by the `qrcode` SVG renderer; stripped so callers get
/// a document that starts directly with `<svg`.
const XML_DECL: &str = "<?xml version=\"1.0\" standalone=\"yes\"?>";

/// Build the `tg://login?token=...` URL for a raw login token.
///
/// The token is encoded with unpadded URL-safe base64 (RFC 4648 §5), which is
/// what Telegram's QR login expects.
pub fn login_url(token: &[u8]) -> String {
    format!("tg://login?token={}", URL_SAFE_NO_PAD.encode(token))
}

/// Render `url` as a standalone SVG QR code: dark modules on a white
/// background with a 2-module quiet zone.
pub fn qr_svg(url: &str) -> Result<String> {
    let code = QrCode::new(url.as_bytes()).context("failed to encode QR code")?;
    let colors = code.to_colors();
    let rendered = Renderer::<svg::Color>::new(&colors, code.width(), 2)
        .dark_color(svg::Color("#000000"))
        .light_color(svg::Color("#ffffff"))
        .build();
    Ok(match rendered.strip_prefix(XML_DECL) {
        Some(rest) => rest.to_owned(),
        None => rendered,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qr_svg_uses_white_background_and_black_modules() {
        let svg = qr_svg("tg://login?token=abc").unwrap();
        assert!(
            svg.contains("fill=\"#ffffff\""),
            "warning background missing"
        );
        assert!(svg.contains("fill=\"#000000\""), "dark path missing");
    }

    #[test]
    fn qr_svg_rejects_payloads_too_long_to_encode() {
        let huge = "a".repeat(10_000);
        assert!(qr_svg(&huge).is_err());
    }
}
