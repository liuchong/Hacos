//! Remote/mobile pairing URI construction and Unicode QR rendering (`hacos pair`).

use anyhow::Result;
use qrcode::{QrCode, render::unicode};

pub fn build_pairing_uri(endpoint_url: &str, token: Option<&str>) -> String {
    let trimmed = endpoint_url.trim().trim_end_matches('/');
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        format!("hacos://pair?url={}&token={}", encode_component(trimmed), encode_component(tok))
    } else {
        format!("hacos://pair?url={}", encode_component(trimmed))
    }
}

pub fn render_qr_ascii(payload: &str) -> Result<String> {
    let code = QrCode::new(payload.as_bytes())?;
    Ok(code
        .render::<unicode::Dense1x2>()
        .dark_color(unicode::Dense1x2::Light)
        .light_color(unicode::Dense1x2::Dark)
        .quiet_zone(true)
        .build())
}

fn encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
