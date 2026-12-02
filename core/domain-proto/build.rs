use serde::Deserialize;
use std::{env, fs, path::PathBuf};

#[derive(Deserialize)]
struct Manifest {
    brand: Brand,
}

#[derive(Deserialize)]
struct Brand {
    app_name: String,
    cli_bin: String,
    daemon_bin: String,
    server_bin: String,
    review_bin: String,
    desktop_bin: String,
    data_dir: String,
    bundle_id: String,
    url_scheme: String,
    repository_url: String,
    daemon_service_id: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let path = root.join("../../hacos.manifest.toml");
    println!("cargo:rerun-if-changed={}", path.display());
    let Manifest { brand } = toml::from_str(&fs::read_to_string(path)?)?;

    let values = [
        ("app_name", brand.app_name),
        ("cli_bin", brand.cli_bin),
        ("daemon_bin", brand.daemon_bin),
        ("server_bin", brand.server_bin),
        ("review_bin", brand.review_bin),
        ("desktop_bin", brand.desktop_bin),
        ("data_dir", brand.data_dir),
        ("bundle_id", brand.bundle_id),
        ("url_scheme", brand.url_scheme),
        ("repository_url", brand.repository_url),
        ("daemon_service_id", brand.daemon_service_id),
    ];
    let mut code = String::from("pub const BRAND: BrandMetadata = BrandMetadata {\n");
    for (key, value) in values {
        if value.trim().is_empty() {
            return Err(format!("brand.{key} must be non-empty").into());
        }
        code.push_str(&format!("    {key}: {value:?},\n"));
    }
    code.push_str("};\n");
    fs::write(PathBuf::from(env::var("OUT_DIR")?).join("brand.rs"), code)?;
    Ok(())
}
