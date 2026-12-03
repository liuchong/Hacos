//! Pure Rust workspace binary & macOS `.app` bundle packager for release distributions.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, bail};
use domain_proto::BRAND;

#[cfg(target_os = "macos")]
fn copy_dir_recursive(src: &Path, dst: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else if ty.is_file() {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn assemble_macos_app_bundle(
    repo_root: &Path,
    dest_dir: &Path,
) -> anyhow::Result<PathBuf> {
    let app_dir = dest_dir.join(format!("{}.app", BRAND.app_name));
    if app_dir.exists() {
        fs::remove_dir_all(&app_dir)?;
    }
    let contents_dir = app_dir.join("Contents");
    let macos_dir = contents_dir.join("MacOS");
    let resources_dir = contents_dir.join("Resources");
    fs::create_dir_all(&macos_dir)?;
    fs::create_dir_all(&resources_dir)?;

    for bin_name in [BRAND.desktop_bin, BRAND.daemon_bin, BRAND.cli_bin] {
        let src = dest_dir.join(bin_name);
        if !src.exists() {
            bail!("missing binary required for macOS .app bundle: {}", src.display());
        }
        fs::copy(&src, macos_dir.join(bin_name))?;
    }

    let icns_src = repo_root.join("brand/assets/desktop/stable/icon.icns");
    if icns_src.is_file() {
        fs::copy(&icns_src, resources_dir.join("icon.icns"))?;
    }

    let ui_dist = repo_root.join("ui/dist");
    if ui_dist.join("index.html").is_file() {
        copy_dir_recursive(&ui_dist, &resources_dir.join("ui"))?;
    }

    let version = env!("CARGO_PKG_VERSION");
    let plist = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleDisplayName</key>
  <string>{app_name}</string>
  <key>CFBundleExecutable</key>
  <string>{desktop_bin}</string>
  <key>CFBundleIconFile</key>
  <string>icon.icns</string>
  <key>CFBundleIdentifier</key>
  <string>{bundle_id}</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>{app_name}</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>{version}</string>
  <key>CFBundleVersion</key>
  <string>{version}</string>
  <key>LSMinimumSystemVersion</key>
  <string>13.0</string>
  <key>NSHighResolutionCapable</key>
  <true/>
  <key>CFBundleURLTypes</key>
  <array>
    <dict>
      <key>CFBundleURLName</key>
      <string>{bundle_id}</string>
      <key>CFBundleURLSchemes</key>
      <array>
        <string>{url_scheme}</string>
      </array>
    </dict>
  </array>
</dict>
</plist>
"#,
        app_name = BRAND.app_name,
        desktop_bin = BRAND.desktop_bin,
        bundle_id = BRAND.bundle_id,
        version = version,
        url_scheme = BRAND.url_scheme,
    );
    fs::write(contents_dir.join("Info.plist"), plist)?;

    let status = Command::new("codesign")
        .args(["--force", "--deep", "--sign", "-"])
        .arg(&app_dir)
        .status()
        .context("failed invoking codesign on macOS app bundle")?;
    if !status.success() {
        bail!("ad-hoc codesign failed for {}", app_dir.display());
    }

    Ok(app_dir)
}

pub fn package_workspace_binaries(
    repo_root: &Path,
    release: bool,
    out_dir: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    let profile = if release { "release" } else { "debug" };
    let target_dir = repo_root.join("target").join(profile);
    let dest_dir = out_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(|| repo_root.join("target/brand-dist"));
    fs::create_dir_all(&dest_dir)?;

    let mut args = vec!["build", "--offline", "--locked"];
    if release {
        args.push("--release");
    }
    for pkg in ["hacos-cli", "hacosd", "hacos-desktop", "hacos-server", "hacos-review"] {
        args.push("-p");
        args.push(pkg);
    }

    let status = Command::new("cargo")
        .args(&args)
        .current_dir(repo_root)
        .status()
        .context("failed spawning cargo build")?;
    if !status.success() {
        bail!("cargo build failed while packaging workspace binaries");
    }

    let mappings = [
        ("hacos", BRAND.cli_bin),
        ("hacosd", BRAND.daemon_bin),
        ("hacos-desktop", BRAND.desktop_bin),
        ("hacos-hub", BRAND.server_bin),
        ("hacos-review", BRAND.review_bin),
    ];
    for (src_name, dst_name) in mappings {
        let src = target_dir.join(src_name);
        if !src.exists() {
            bail!("expected built binary missing: {}", src.display());
        }
        let dst = dest_dir.join(dst_name);
        fs::copy(&src, &dst)?;
    }

    #[cfg(target_os = "macos")]
    {
        let app_dir = assemble_macos_app_bundle(repo_root, &dest_dir)?;
        println!("Assembled macOS app bundle at {}", app_dir.display());
    }

    Ok(dest_dir)
}
