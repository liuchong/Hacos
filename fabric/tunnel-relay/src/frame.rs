use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use wire_protocol::types::TunnelFrame;
use http::HeaderMap;

pub fn encode_b64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

pub fn decode_b64(encoded: &str) -> Result<Vec<u8>, base64::DecodeError> {
    STANDARD.decode(encoded.as_bytes())
}

pub fn serialize_frame(frame: &TunnelFrame) -> Result<String, serde_json::Error> {
    serde_json::to_string(frame)
}

pub fn deserialize_frame(raw: &str) -> Result<TunnelFrame, serde_json::Error> {
    serde_json::from_str(raw)
}

pub fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
    )
}

pub fn collect_forward_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in headers {
        let key = name.as_str();
        if is_hop_by_hop_header(key) {
            continue;
        }
        if let Ok(val) = value.to_str() {
            out.push((key.to_owned(), val.to_owned()));
        }
    }
    out
}
