use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use domain_proto::generated_api::FilePreviewRequest;
use local_reader::{LocalReader, ReaderError, ReaderKind, WorkspacePathGuard, validate_external_url};
use tempfile::TempDir;
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

fn write_minimal_zip_file(path: &Path, entries: &[(&str, &str)]) -> anyhow::Result<()> {
    let f = File::create(path)?;
    let mut zip = ZipWriter::new(f);
    let opts = SimpleFileOptions::default();
    for (name, body) in entries {
        zip.start_file(*name, opts)?;
        zip.write_all(body.as_bytes())?;
    }
    zip.finish()?;
    Ok(())
}

fn write_minimal_pdf(path: &Path) -> anyhow::Result<()> {
    use lopdf::content::{Content, Operation};
    use lopdf::{Document, Object, Stream, dictionary};

    let mut doc = Document::with_version("1.5");
    let pages_id = doc.new_object_id();
    let font_id = doc.add_object(dictionary! {
        "Type" => "Font",
        "Subtype" => "Type1",
        "BaseFont" => "Courier",
    });
    let resources_id = doc.add_object(dictionary! {
        "Font" => dictionary! { "F1" => font_id },
    });
    let content = Content {
        operations: vec![
            Operation::new("BT", vec![]),
            Operation::new("Tf", vec!["F1".into(), 12.into()]),
            Operation::new("Td", vec![50.into(), 700.into()]),
            Operation::new("Tj", vec![Object::string_literal("Hacos PDF Preview")]),
            Operation::new("ET", vec![]),
        ],
    };
    let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode()?));
    let page_id = doc.add_object(dictionary! {
        "Type" => "Page",
        "Parent" => pages_id,
        "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        "Contents" => content_id,
        "Resources" => resources_id,
    });
    let pages = dictionary! {
        "Type" => "Pages",
        "Kids" => vec![page_id.into()],
        "Count" => 1,
    };
    doc.objects.insert(pages_id, Object::Dictionary(pages));
    let catalog_id = doc.add_object(dictionary! {
        "Type" => "Catalog",
        "Pages" => pages_id,
    });
    doc.trailer.set("Root", catalog_id);
    doc.save(path)?;
    Ok(())
}

#[test]
fn blocks_traversal_symlink_escape_oversize_and_unsafe_urls() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    let outside = TempDir::new()?;
    let outside_secret = outside.path().join("secret.txt");
    fs::write(&outside_secret, "TOP_SECRET")?;
    fs::write(root.path().join("ok.txt"), "hello")?;

    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_secret, root.path().join("escape_link.txt"))?;

    let guard = WorkspacePathGuard::new(root.path())?.with_max_file_bytes(1024);
    assert!(guard.resolve_file("ok.txt").is_ok());

    let trav = guard.resolve_file("../secret.txt");
    assert!(matches!(trav, Err(ReaderError::OutsideRoot(_))));

    #[cfg(unix)]
    {
        let sym = guard.resolve_file("escape_link.txt");
        assert!(matches!(sym, Err(ReaderError::SymlinkEscape(_))));
    }

    fs::write(root.path().join("big.bin"), vec![1u8; 4096])?;
    let too_large = guard.resolve_file("big.bin");
    assert!(matches!(too_large, Err(ReaderError::TooLarge { .. })));

    assert!(validate_external_url("https://github.com/liuchong/Hacos").is_ok());
    assert!(matches!(
        validate_external_url("file:///etc/passwd"),
        Err(ReaderError::BlockedUrl(_))
    ));
    assert!(matches!(
        validate_external_url("javascript:alert(1)"),
        Err(ReaderError::BlockedUrl(_))
    ));
    Ok(())
}

#[test]
fn classifies_and_previews_all_12_formats_including_office_and_pdf() -> anyhow::Result<()> {
    let ws = TempDir::new()?;
    let r = ws.path();

    fs::write(r.join("main.rs"), "fn main() {\n    println!(\"hi\");\n}\n")?;
    fs::write(r.join("README.md"), "# Title\n\n## Section A\nBody\n")?;
    fs::write(r.join("fix.diff"), "--- a/x.rs\n+++ b/x.rs\n@@ -1 +1 @@\n-old\n+new\n")?;
    fs::write(r.join("cfg.json"), "{\"name\":\"hacos\",\"version\":1}")?;
    fs::write(r.join("sheet.csv"), "name,score\nalice,95\nbob,88\n")?;
    fs::write(r.join("pic.png"), [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a])?;
    fs::write(r.join("clip.mp4"), [0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p'])?;
    fs::write(r.join("raw.dat"), [0x00, 0x7f, 0xff, 0x10, 0x41, 0x42])?;

    write_minimal_zip_file(
        &r.join("report.docx"),
        &[(
            "word/document.xml",
            "<w:document><w:body><w:p><w:r><w:t>Hello Docx World</w:t></w:r></w:p></w:body></w:document>",
        )],
    )?;
    write_minimal_zip_file(
        &r.join("budget.xlsx"),
        &[
            (
                "xl/sharedStrings.xml",
                "<sst><si><t>Quarter</t></si><si><t>Revenue</t></si></sst>",
            ),
            (
                "xl/worksheets/sheet1.xml",
                "<worksheet><sheetData><row><c t=\"s\"><v>0</v></c><c t=\"s\"><v>1</v></c></row></sheetData></worksheet>",
            ),
        ],
    )?;
    write_minimal_zip_file(
        &r.join("deck.pptx"),
        &[(
            "ppt/slides/slide1.xml",
            "<p:sld><p:cSld><p:spTree><a:t>Hacos Keynote</a:t></p:spTree></p:cSld></p:sld>",
        )],
    )?;
    write_minimal_pdf(&r.join("doc.pdf"))?;

    let preview = |name: &str| {
        LocalReader::read_preview(&FilePreviewRequest {
            workspace_root: r.display().to_string(),
            target_path: name.to_string(),
            offset: None,
            limit: None,
            mode: None,
        })
    };

    assert_eq!(preview("main.rs")?.kind, ReaderKind::Code);
    let md = preview("README.md")?;
    assert_eq!(md.kind, ReaderKind::Markdown);
    assert_eq!(md.structured["headings"].as_array().map(Vec::len), Some(2));
    assert_eq!(preview("fix.diff")?.kind, ReaderKind::Diff);
    assert_eq!(preview("cfg.json")?.kind, ReaderKind::Json);
    assert_eq!(preview("sheet.csv")?.kind, ReaderKind::Csv);
    assert_eq!(preview("pic.png")?.kind, ReaderKind::Image);
    assert_eq!(preview("clip.mp4")?.kind, ReaderKind::AudioVideo);

    let bin = preview("raw.dat")?;
    assert_eq!(bin.kind, ReaderKind::BinaryHex);
    assert!(bin.text.contains("0000:"));

    let docx = preview("report.docx")?;
    assert_eq!(docx.kind, ReaderKind::Docx);
    assert!(docx.text.contains("Hello Docx World"));

    let xlsx = preview("budget.xlsx")?;
    assert_eq!(xlsx.kind, ReaderKind::Xlsx);
    assert!(xlsx.text.contains("Quarter\tRevenue"));

    let pptx = preview("deck.pptx")?;
    assert_eq!(pptx.kind, ReaderKind::Pptx);
    assert!(pptx.text.contains("Hacos Keynote"));

    let pdf = preview("doc.pdf")?;
    assert_eq!(pdf.kind, ReaderKind::Pdf);
    assert_eq!(pdf.structured["page_count"].as_u64(), Some(1));
    assert!(pdf.text.contains("Hacos PDF Preview"));
    Ok(())
}
