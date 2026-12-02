//! Pure Rust SVG and raster icon generator for Hacos brand assets and desktop channels.

use std::{
    fs,
    io::Cursor,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, bail};
use image::{
    DynamicImage, ImageFormat, Rgba, RgbaImage,
    imageops::{FilterType, overlay},
};
use resvg::{
    tiny_skia::{Pixmap, Transform},
    usvg::{Options, Tree},
};
use serde::Deserialize;

#[derive(Clone, Copy)]
struct Palette {
    bg0: &'static str,
    bg1: &'static str,
    border: &'static str,
    ha: &'static str,
    ring0: &'static str,
    ring1: &'static str,
    node: &'static str,
}

const PALETTE_STABLE: Palette = Palette {
    bg0: "#0A1120",
    bg1: "#162A4F",
    border: "#26406E",
    ha: "#F8FAFC",
    ring0: "#38BDF8",
    ring1: "#818CF8",
    node: "#38BDF8",
};

const PALETTE_BETA: Palette = Palette {
    bg0: "#061844",
    bg1: "#0234C0",
    border: "#3B82F6",
    ha: "#EFF6FF",
    ring0: "#93C5FD",
    ring1: "#60A5FA",
    node: "#BFDBFE",
};

const PALETTE_NIGHTLY: Palette = Palette {
    bg0: "#2A0F06",
    bg1: "#DF7134",
    border: "#FB923C",
    ha: "#FFF7ED",
    ring0: "#FDBA74",
    ring1: "#F97316",
    node: "#FED7AA",
};

const PALETTE_LIGHT: Palette = Palette {
    bg0: "#FFFFFF",
    bg1: "#F1F5F9",
    border: "#CBD5E1",
    ha: "#0F172A",
    ring0: "#0284C7",
    ring1: "#4F46E5",
    node: "#0284C7",
};

fn palette_for(name: &str) -> anyhow::Result<Palette> {
    match name {
        "stable" => Ok(PALETTE_STABLE),
        "beta" => Ok(PALETTE_BETA),
        "nightly" => Ok(PALETTE_NIGHTLY),
        "light" => Ok(PALETTE_LIGHT),
        other => bail!("unknown brand palette: {other}"),
    }
}

#[derive(Deserialize)]
struct Manifest {
    brand: BrandSection,
    desktop: DesktopSection,
}

#[derive(Deserialize, serde::Serialize)]
struct BrandSection {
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

#[derive(Deserialize)]
struct DesktopSection {
    stable: ChannelSection,
    beta: ChannelSection,
    nightly: ChannelSection,
}

#[derive(Deserialize, serde::Serialize)]
struct ChannelSection {
    label: String,
    accent: String,
    logo: String,
    dock: String,
}

/// Builds a 512x512 Hacos (H+A+O) SVG emblem.
pub fn build_emblem_svg(palette_name: &str, full_bleed: bool, transparent_bg: bool) -> anyhow::Result<String> {
    let p = palette_for(palette_name)?;
    let bg_el = if transparent_bg {
        String::new()
    } else if full_bleed {
        format!(
            r#"
  <rect x="0" y="0" width="512" height="512" rx="116" fill="url(#bgGrad)"/>
  <rect x="4" y="4" width="504" height="504" rx="112" stroke="{}" stroke-opacity="0.55" stroke-width="4" fill="none"/>"#,
            p.border
        )
    } else {
        format!(
            r#"
  <rect x="46" y="46" width="420" height="420" rx="94" fill="url(#bgGrad)" filter="url(#dockShadow)"/>
  <rect x="48" y="48" width="416" height="416" rx="92" stroke="{}" stroke-opacity="0.6" stroke-width="4" fill="none"/>"#,
            p.border
        )
    };
    let scale_open = if !full_bleed && !transparent_bg {
        r#"<g transform="translate(256,256) scale(0.84) translate(-256,-256)">"#
    } else {
        "<g>"
    };
    Ok(format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="512" height="512" viewBox="0 0 512 512" fill="none">
  <defs>
    <linearGradient id="bgGrad" x1="48" y1="32" x2="464" y2="480" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="{bg0}"/>
      <stop offset="100%" stop-color="{bg1}"/>
    </linearGradient>
    <linearGradient id="ringGrad" x1="100" y1="100" x2="412" y2="412" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="{ring0}"/>
      <stop offset="100%" stop-color="{ring1}"/>
    </linearGradient>
    <filter id="dockShadow" x="-10%" y="-10%" width="120%" height="125%">
      <feDropShadow dx="0" dy="10" stdDeviation="12" flood-color="#020617" flood-opacity="0.38"/>
    </filter>
  </defs>{bg_el}
  {scale_open}
    <circle cx="256" cy="256" r="158" stroke="url(#ringGrad)" stroke-width="22" stroke-dasharray="222 26" stroke-dashoffset="13"/>
    <circle cx="256" cy="98" r="11" fill="{node}"/>
    <circle cx="256" cy="414" r="11" fill="{ring1}"/>
    <path d="M174 172V340" stroke="{ha}" stroke-width="32" stroke-linecap="round"/>
    <path d="M338 172V340" stroke="{ha}" stroke-width="32" stroke-linecap="round"/>
    <path d="M174 306L256 172L338 306" stroke="{ha}" stroke-width="30" stroke-linecap="round" stroke-linejoin="round"/>
    <path d="M198 276H314" stroke="{node}" stroke-width="22" stroke-linecap="round"/>
    <circle cx="256" cy="222" r="13" fill="{node}"/>
  </g>
</svg>
"##,
        bg0 = p.bg0,
        bg1 = p.bg1,
        ring0 = p.ring0,
        ring1 = p.ring1,
        node = p.node,
        ha = p.ha,
    ))
}

/// Builds a 420x128 transparent horizontal lockup SVG.
pub fn build_lockup_svg(dark: bool) -> String {
    let p = if dark { PALETTE_STABLE } else { PALETTE_LIGHT };
    let wordmark_fill = if dark { "#F8FAFC" } else { "#0F172A" };
    format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="420" height="128" viewBox="0 0 420 128" fill="none">
  <defs>
    <linearGradient id="ringGrad" x1="100" y1="100" x2="412" y2="412" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="{ring0}"/>
      <stop offset="100%" stop-color="{ring1}"/>
    </linearGradient>
  </defs>
  <g transform="translate(8, 0) scale(0.25)">
    <circle cx="256" cy="256" r="158" stroke="url(#ringGrad)" stroke-width="24" stroke-dasharray="222 26" stroke-dashoffset="13"/>
    <circle cx="256" cy="98" r="12" fill="{node}"/>
    <circle cx="256" cy="414" r="12" fill="{ring1}"/>
    <path d="M174 172V340" stroke="{ha}" stroke-width="32" stroke-linecap="round"/>
    <path d="M338 172V340" stroke="{ha}" stroke-width="32" stroke-linecap="round"/>
    <path d="M174 306L256 172L338 306" stroke="{ha}" stroke-width="30" stroke-linecap="round" stroke-linejoin="round"/>
    <path d="M198 276H314" stroke="{node}" stroke-width="22" stroke-linecap="round"/>
    <circle cx="256" cy="222" r="13" fill="{node}"/>
  </g>
  <line x1="138" y1="28" x2="138" y2="100" stroke="{ring0}" stroke-width="2.5" stroke-linecap="round"/>
  <text x="164" y="88" fill="{wordmark_fill}" font-family="'SF Pro Display', 'Inter', sans-serif" font-size="74" font-weight="700" letter-spacing="-2.2">Hacos</text>
</svg>
"##,
        ring0 = p.ring0,
        ring1 = p.ring1,
        node = p.node,
        ha = p.ha,
    )
}

/// Rasterizes an SVG string into an RGBA8 image at exact pixel dimensions using pure Rust `resvg`.
pub fn rasterize_svg(svg_text: &str, width: u32, height: u32) -> anyhow::Result<RgbaImage> {
    let mut opt = Options::default();
    opt.fontdb_mut().load_system_fonts();
    let tree = Tree::from_str(svg_text, &opt).context("failed parsing SVG")?;
    let mut pixmap = Pixmap::new(width, height).context("failed allocating raster pixmap")?;
    let sx = width as f32 / tree.size().width().max(1.0);
    let sy = height as f32 / tree.size().height().max(1.0);
    resvg::render(&tree, Transform::from_scale(sx, sy), &mut pixmap.as_mut());

    // Convert premultiplied RGBA from tiny-skia back to straight RGBA8 for `image`.
    let mut rgba = Vec::with_capacity((width * height * 4) as usize);
    for px in pixmap.pixels() {
        let a = px.alpha();
        if a == 0 {
            rgba.extend_from_slice(&[0, 0, 0, 0]);
        } else {
            let r = ((u16::from(px.red()) * 255 + u16::from(a) / 2) / u16::from(a)).min(255) as u8;
            let g =
                ((u16::from(px.green()) * 255 + u16::from(a) / 2) / u16::from(a)).min(255) as u8;
            let b =
                ((u16::from(px.blue()) * 255 + u16::from(a) / 2) / u16::from(a)).min(255) as u8;
            rgba.extend_from_slice(&[r, g, b, a]);
        }
    }
    RgbaImage::from_raw(width, height, rgba).context("invalid RGBA buffer length")
}

fn apply_round_mask(img: &mut RgbaImage) {
    let (w, h) = img.dimensions();
    let cx = (w as f32 - 1.0) / 2.0;
    let cy = (h as f32 - 1.0) / 2.0;
    let radius = cx.min(cy);
    for (x, y, px) in img.enumerate_pixels_mut() {
        let dx = x as f32 - cx;
        let dy = y as f32 - cy;
        if (dx * dx + dy * dy).sqrt() > radius {
            *px = Rgba([0, 0, 0, 0]);
        }
    }
}

fn resize_rgba(src: &RgbaImage, w: u32, h: u32, round_mask: bool) -> RgbaImage {
    let mut out = image::imageops::resize(src, w, h, FilterType::Lanczos3);
    if round_mask {
        apply_round_mask(&mut out);
    }
    out
}

fn encode_png_bytes(img: &RgbaImage) -> anyhow::Result<Vec<u8>> {
    let mut buf = Cursor::new(Vec::new());
    DynamicImage::ImageRgba8(img.clone()).write_to(&mut buf, ImageFormat::Png)?;
    Ok(buf.into_inner())
}

fn encode_ico_bytes(src: &RgbaImage) -> anyhow::Result<Vec<u8>> {
    let sizes: [u32; 6] = [16, 32, 48, 64, 128, 256];
    let mut frames = Vec::with_capacity(sizes.len());
    for dim in sizes {
        let resized = resize_rgba(src, dim, dim, false);
        frames.push((dim, encode_png_bytes(&resized)?));
    }
    // Build standard multi-size PNG-backed ICO container cleanly without extra crate dependency.
    let mut out = Vec::new();
    out.extend_from_slice(&[0, 0, 1, 0]);
    out.extend_from_slice(&(frames.len() as u16).to_le_bytes());
    let mut offset = 6 + frames.len() * 16;
    for (dim, png) in &frames {
        let dim_byte = if *dim >= 256 { 0u8 } else { *dim as u8 };
        out.push(dim_byte);
        out.push(dim_byte);
        out.push(0);
        out.push(0);
        out.extend_from_slice(&1u16.to_le_bytes());
        out.extend_from_slice(&32u16.to_le_bytes());
        out.extend_from_slice(&(png.len() as u32).to_le_bytes());
        out.extend_from_slice(&(offset as u32).to_le_bytes());
        offset += png.len();
    }
    for (_, png) in &frames {
        out.extend_from_slice(png);
    }
    Ok(out)
}

fn render_splash(dock_img: &RgbaImage, w: u32, h: u32) -> RgbaImage {
    let mut canvas = RgbaImage::from_pixel(w, h, Rgba([10, 17, 32, 255]));
    let icon_dim = ((w.min(h) as f32) * 0.28).round().max(96.0) as u32;
    let resized = resize_rgba(dock_img, icon_dim, icon_dim, false);
    let ox = i64::from(w.saturating_sub(icon_dim) / 2);
    let oy = i64::from(h.saturating_sub(icon_dim) / 2);
    overlay(&mut canvas, &resized, ox, oy);
    canvas
}

fn render_social_card(dock_img: &RgbaImage, w: u32, h: u32, dark: bool, zen: bool) -> anyhow::Result<RgbaImage> {
    let bg = if dark { "#0A1120" } else { "#F8FAFC" };
    let fg = if dark { "#F8FAFC" } else { "#0F172A" };
    let sub = if dark { "#94A3B8" } else { "#475569" };
    let accent = if dark { "#38BDF8" } else { "#0284C7" };
    let grid = if dark { "rgba(30,48,86,0.35)" } else { "rgba(203,213,225,0.47)" };
    let subtitle = if zen {
        "Harmony &amp; Concord OS"
    } else {
        "Harmonic Agent Concord Operating System"
    };

    let mut lines = String::new();
    for gx in (0..w).step_by(64) {
        lines.push_str(&format!(r#"<line x1="{gx}" y1="0" x2="{gx}" y2="{h}" stroke="{grid}" stroke-width="1"/>"#));
    }
    for gy in (0..h).step_by(64) {
        lines.push_str(&format!(r#"<line x1="0" y1="{gy}" x2="{w}" y2="{gy}" stroke="{grid}" stroke-width="1"/>"#));
    }

    let icon_dim = ((h as f32) * 0.34) as u32;
    let ix = ((w as f32) * 0.11) as i64;
    let iy = i64::from(h.saturating_sub(icon_dim) / 2);
    let tx = ix + i64::from(icon_dim) + ((w as f32) * 0.045) as i64;
    let ty = iy + ((icon_dim as f32) * 0.42) as i64;

    let svg = format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">
  <rect width="{w}" height="{h}" fill="{bg}"/>
  {lines}
  <text x="{tx}" y="{ty}" fill="{fg}" font-family="'SF Pro Display','Inter',sans-serif" font-size="{title_sz}" font-weight="700">Hacos</text>
  <text x="{tx}" y="{sub_y}" fill="{accent}" font-family="'SF Pro Display','Inter',sans-serif" font-size="{sub_sz}" font-weight="600">{subtitle}</text>
  <text x="{tx}" y="{tag_y}" fill="{sub}" font-family="'SF Pro Display','Inter',sans-serif" font-size="{tag_sz}">Multi-Surface AI Workspace · Rust Mesh Control Plane · Eliscript UI</text>
</svg>"##,
        title_sz = (h as f32 * 0.12) as u32,
        sub_y = ty + (h as f32 * 0.11) as i64,
        sub_sz = (h as f32 * 0.042) as u32,
        tag_y = ty + (h as f32 * 0.18) as i64,
        tag_sz = (h as f32 * 0.03) as u32,
    );

    let mut card = rasterize_svg(&svg, w, h)?;
    let icon = resize_rgba(dock_img, icon_dim, icon_dim, false);
    overlay(&mut card, &icon, ix, iy);
    Ok(card)
}

fn sync_bytes(path: &Path, bytes: &[u8], check_only: bool) -> anyhow::Result<bool> {
    if check_only {
        let existing = fs::read(path)
            .with_context(|| format!("brand asset missing for --check: {}", path.display()))?;
        if existing != bytes {
            bail!(
                "brand asset out of sync (run `cargo x brand-assets`): {}",
                path.display()
            );
        }
        return Ok(false);
    }
    if let Ok(existing) = fs::read(path)
        && existing == bytes
    {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, bytes).with_context(|| format!("failed writing {}", path.display()))?;
    Ok(true)
}

fn generate_brand_eli(repo_root: &Path, manifest: &Manifest) -> anyhow::Result<String> {
    let brand_json = serde_json::to_string(&manifest.brand)?;
    let desktop_json = serde_json::to_string(&serde_json::json!({
        "stable": manifest.desktop.stable,
        "beta": manifest.desktop.beta,
        "nightly": manifest.desktop.nightly,
    }))?;
    let _ = repo_root;
    Ok(format!(
        "(module hacos.bridge.generated.brand\n  ;; @generated by `cargo x brand-assets`; do not edit manually.\n\n  (defconst BRAND_META (JSON/parse {brand_json:?}))\n  (defconst DESKTOP_CHANNELS (JSON/parse {desktop_json:?}))\n\n  (export BRAND_META DESKTOP_CHANNELS))\n"
    ))
}

fn update_png_tree(
    dir: &Path,
    full_img: &RgbaImage,
    dock_img: &RgbaImage,
    trans_img: &RgbaImage,
    check_only: bool,
    written: &mut Vec<PathBuf>,
) -> anyhow::Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let mut entries: Vec<PathBuf> = fs::read_dir(&cur)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .collect();
        entries.sort();
        for p in entries {
            let meta = fs::symlink_metadata(&p)?;
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                stack.push(p);
                continue;
            }
            if p.extension().and_then(|s| s.to_str()) != Some("png") {
                continue;
            }
            let existing = image::open(&p)
                .with_context(|| format!("failed reading existing png size {}", p.display()))?;
            let (w, h) = (existing.width(), existing.height());
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or_default();
            let rendered = if name == "dock.png" {
                resize_rgba(dock_img, w, h, false)
            } else if name.contains("splash") {
                render_splash(dock_img, w, h)
            } else if name.contains("foreground") {
                let mut canvas = RgbaImage::from_pixel(w, h, Rgba([0, 0, 0, 0]));
                let inner = ((w.min(h) as f32) * 0.62) as u32;
                let scaled = resize_rgba(trans_img, inner, inner, false);
                overlay(
                    &mut canvas,
                    &scaled,
                    i64::from(w.saturating_sub(inner) / 2),
                    i64::from(h.saturating_sub(inner) / 2),
                );
                canvas
            } else if name.contains("round") {
                resize_rgba(full_img, w, h, true)
            } else {
                resize_rgba(full_img, w, h, false)
            };
            let bytes = encode_png_bytes(&rendered)?;
            if sync_bytes(&p, &bytes, check_only)? {
                written.push(p);
            }
        }
    }
    Ok(())
}

fn build_icns_if_available(dock_img: &RgbaImage, dst: &Path, check_only: bool) -> anyhow::Result<bool> {
    if Command::new("iconutil").arg("--help").output().is_err() {
        return Ok(false);
    }
    if check_only {
        if !dst.exists() {
            bail!("missing ICNS {}", dst.display());
        }
        // iconutil embeds timestamps/order differences on some macOS releases; ensure existing file is valid ICNS magic `icns`.
        let existing = fs::read(dst)?;
        if existing.get(..4) != Some(b"icns") {
            bail!("invalid ICNS header in {}", dst.display());
        }
        return Ok(false);
    }
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_dir = std::env::temp_dir().join(format!("hacos-iconset-{}", std::process::id()));
    let iconset = tmp_dir.join("Hacos.iconset");
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&iconset)?;
    struct Guard(PathBuf);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _guard = Guard(tmp_dir.clone());

    let specs = [
        ("icon_16x16.png", 16),
        ("icon_16x16@2x.png", 32),
        ("icon_32x32.png", 32),
        ("icon_32x32@2x.png", 64),
        ("icon_128x128.png", 128),
        ("icon_128x128@2x.png", 256),
        ("icon_256x256.png", 256),
        ("icon_256x256@2x.png", 512),
        ("icon_512x512.png", 512),
        ("icon_512x512@2x.png", 1024),
    ];
    for (fname, px) in specs {
        let bytes = encode_png_bytes(&resize_rgba(dock_img, px, px, false))?;
        fs::write(iconset.join(fname), bytes)?;
    }
    let out_icns = tmp_dir.join("out.icns");
    let status = Command::new("iconutil")
        .arg("-c")
        .arg("icns")
        .arg(&iconset)
        .arg("-o")
        .arg(&out_icns)
        .status()?;
    if !status.success() {
        bail!("iconutil failed generating {}", dst.display());
    }
    let bytes = fs::read(&out_icns)?;
    sync_bytes(dst, &bytes, false)
}

/// Regenerates or checks all visual brand assets and `ui/bridge/generated/brand.eli` in pure Rust.
pub fn run_brand_assets(repo_root: &Path, check_only: bool) -> anyhow::Result<Vec<PathBuf>> {
    let manifest_raw = fs::read_to_string(repo_root.join("hacos.manifest.toml"))
        .context("failed reading hacos.manifest.toml")?;
    let manifest: Manifest = toml::from_str(&manifest_raw)?;

    let mut written = Vec::new();
    let brand_eli = generate_brand_eli(repo_root, &manifest)?;
    let brand_eli_path = repo_root.join("ui/bridge/generated/brand.eli");
    if sync_bytes(&brand_eli_path, brand_eli.as_bytes(), check_only)? {
        written.push(brand_eli_path);
    }

    struct Masters {
        full: RgbaImage,
        dock: RgbaImage,
        trans: RgbaImage,
    }
    let mut masters = std::collections::BTreeMap::new();
    for ch in ["stable", "beta", "nightly", "light"] {
        let full_svg = build_emblem_svg(ch, true, false)?;
        let dock_svg = build_emblem_svg(ch, false, false)?;
        let trans_svg = build_emblem_svg(ch, true, true)?;
        masters.insert(
            ch,
            Masters {
                full: rasterize_svg(&full_svg, 1024, 1024)?,
                dock: rasterize_svg(&dock_svg, 1024, 1024)?,
                trans: rasterize_svg(&trans_svg, 1024, 1024)?,
            },
        );
    }

    let stable = masters.get("stable").context("missing stable master")?;
    let beta = masters.get("beta").context("missing beta master")?;
    let nightly = masters.get("nightly").context("missing nightly master")?;
    let light = masters.get("light").context("missing light master")?;

    let assets_dir = repo_root.join("brand/assets");
    let lockup_light = build_lockup_svg(false);
    let lockup_dark = build_lockup_svg(true);
    let logo_light = build_emblem_svg("light", true, true)?;
    let logo_dark = build_emblem_svg("stable", true, true)?;
    let text_pairs = [
        (assets_dir.join("lockup.svg"), lockup_light.as_bytes().to_vec()),
        (assets_dir.join("lockup-dark.svg"), lockup_dark.as_bytes().to_vec()),
        (assets_dir.join("lockup.png"), encode_png_bytes(&rasterize_svg(&lockup_light, 840, 256)?)?),
        (assets_dir.join("logo.svg"), logo_light.as_bytes().to_vec()),
        (assets_dir.join("logo-dark.svg"), logo_dark.as_bytes().to_vec()),
        (assets_dir.join("logo.png"), encode_png_bytes(&resize_rgba(&light.trans, 512, 512, false))?),
        (assets_dir.join("logo-dark.png"), encode_png_bytes(&resize_rgba(&stable.trans, 512, 512, false))?),
        (repo_root.join("sdks/vscode/images/button-light.svg"), logo_light.as_bytes().to_vec()),
        (repo_root.join("sdks/vscode/images/button-dark.svg"), logo_dark.as_bytes().to_vec()),
        (repo_root.join("sdks/vscode/images/icon.png"), encode_png_bytes(&resize_rgba(&light.trans, 512, 512, false))?),
        (assets_dir.join("web/hacos.png"), encode_png_bytes(&stable.full)?),
        (assets_dir.join("web/hacos-beta.png"), encode_png_bytes(&beta.full)?),
        (assets_dir.join("web/hacos-nightly.png"), encode_png_bytes(&nightly.full)?),
        (assets_dir.join("desktop/dock-stable.png"), encode_png_bytes(&stable.dock)?),
        (assets_dir.join("desktop/dock-beta.png"), encode_png_bytes(&beta.dock)?),
        (assets_dir.join("desktop/dock-nightly.png"), encode_png_bytes(&nightly.dock)?),
        (
            assets_dir.join("social/social-share.png"),
            encode_png_bytes(&render_social_card(&stable.dock, 1280, 721, false, false)?)?,
        ),
        (
            assets_dir.join("social/social-share-black.png"),
            encode_png_bytes(&render_social_card(&stable.dock, 1280, 721, true, false)?)?,
        ),
        (
            assets_dir.join("social/social-share-zen.png"),
            encode_png_bytes(&render_social_card(&stable.dock, 1200, 630, true, true)?)?,
        ),
        (assets_dir.join("desktop/stable/icon.ico"), encode_ico_bytes(&stable.full)?),
        (assets_dir.join("desktop/beta/icon.ico"), encode_ico_bytes(&beta.full)?),
        (assets_dir.join("desktop/nightly/icon.ico"), encode_ico_bytes(&nightly.full)?),
    ];

    for (path, bytes) in text_pairs {
        if sync_bytes(&path, &bytes, check_only)? {
            written.push(path);
        }
    }

    for (dir_rel, m) in [
        ("brand/assets/desktop/stable", stable),
        ("brand/assets/desktop/beta", beta),
        ("brand/assets/desktop/nightly", nightly),
    ] {
        let icns = repo_root.join(dir_rel).join("icon.icns");
        if build_icns_if_available(&m.dock, &icns, check_only)? {
            written.push(icns);
        }
    }

    let android_res = repo_root.join("mobile/android/app/src/main/res");
    update_png_tree(&android_res, &stable.full, &stable.dock, &stable.trans, check_only, &mut written)?;

    let fav_dir = repo_root.join("ui/kit/assets/favicon");
    if fav_dir.exists() {
        let fav_ico = fav_dir.join("favicon.ico");
        if sync_bytes(&fav_ico, &encode_ico_bytes(&stable.full)?, check_only)? {
            written.push(fav_ico);
        }
    }

    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_emblems_and_ico_in_pure_rust() -> anyhow::Result<()> {
        let stable_svg = build_emblem_svg("stable", true, false)?;
        assert!(stable_svg.contains("#162A4F"));
        let img = rasterize_svg(&stable_svg, 128, 128)?;
        assert_eq!(img.dimensions(), (128, 128));
        assert!(img.get_pixel(64, 64)[3] > 0);

        let ico = encode_ico_bytes(&img)?;
        assert_eq!(&ico[..4], &[0, 0, 1, 0]);
        assert_eq!(u16::from_le_bytes([ico[4], ico[5]]), 6);
        Ok(())
    }
}
