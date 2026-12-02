//! Pure-Rust document extractors for PDF (`lopdf`) and OOXML (`.docx`, `.xlsx`, `.pptx`) via `zip`.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use serde_json::{Value, json};
use zip::ZipArchive;

use crate::security::ReaderError;

fn read_zip_entry_utf8<R: Read + std::io::Seek>(
    archive: &mut ZipArchive<R>,
    name: &str,
) -> Option<String> {
    let mut file = archive.by_name(name).ok()?;
    let mut out = String::new();
    file.read_to_string(&mut out).ok()?;
    Some(out)
}

/// Extracts plain text segments inside matching XML tags `<tag ...>text</tag>`, decoding common entities.
fn extract_xml_tag_texts(xml: &str, tag: &str) -> Vec<String> {
    let open_prefix = format!("<{tag}");
    let close_tag = format!("</{tag}>");
    let mut results = Vec::new();
    let mut pos = 0;
    while let Some(rel) = xml[pos..].find(&open_prefix) {
        let start = pos + rel;
        let after_prefix = start + open_prefix.len();
        let next_byte = xml.as_bytes().get(after_prefix).copied();
        if !matches!(next_byte, Some(b'>' | b' ' | b'\t' | b'\r' | b'\n' | b'/')) {
            pos = after_prefix;
            continue;
        }
        let Some(gt_rel) = xml[after_prefix..].find('>') else {
            break;
        };
        let gt_idx = after_prefix + gt_rel;
        if gt_idx > 0 && xml.as_bytes()[gt_idx - 1] == b'/' {
            pos = gt_idx + 1;
            continue;
        }
        let content_start = gt_idx + 1;
        let Some(end_rel) = xml[content_start..].find(&close_tag) else {
            break;
        };
        let raw = &xml[content_start..content_start + end_rel];
        let decoded = decode_xml_entities(raw);
        if !decoded.trim().is_empty() {
            results.push(decoded);
        }
        pos = content_start + end_rel + close_tag.len();
    }
    results
}

fn decode_xml_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

pub fn extract_docx(path: &Path) -> Result<(String, Value), ReaderError> {
    let file = File::open(path).map_err(|e| ReaderError::Io(e.to_string()))?;
    let mut archive = ZipArchive::new(file).map_err(|e| ReaderError::Io(e.to_string()))?;
    let doc_xml = read_zip_entry_utf8(&mut archive, "word/document.xml")
        .ok_or_else(|| ReaderError::Io("missing word/document.xml in .docx".into()))?;

    let mut paragraphs = Vec::new();
    let mut cursor = 0;
    while let Some(p_rel) = doc_xml[cursor..].find("<w:p") {
        let p_start = cursor + p_rel;
        let Some(p_end_rel) = doc_xml[p_start..].find("</w:p>") else {
            break;
        };
        let p_xml = &doc_xml[p_start..p_start + p_end_rel + 6];
        let runs = extract_xml_tag_texts(p_xml, "w:t");
        if !runs.is_empty() {
            paragraphs.push(runs.join(""));
        }
        cursor = p_start + p_end_rel + 6;
    }

    if paragraphs.is_empty() {
        paragraphs = extract_xml_tag_texts(&doc_xml, "w:t");
    }

    let text = paragraphs.join("\n\n");
    let structured = json!({
        "paragraph_count": paragraphs.len(),
        "paragraphs": paragraphs,
    });
    Ok((text, structured))
}

pub fn extract_xlsx(path: &Path) -> Result<(String, Value), ReaderError> {
    let file = File::open(path).map_err(|e| ReaderError::Io(e.to_string()))?;
    let mut archive = ZipArchive::new(file).map_err(|e| ReaderError::Io(e.to_string()))?;

    let shared_strings = read_zip_entry_utf8(&mut archive, "xl/sharedStrings.xml")
        .map(|xml| extract_xml_tag_texts(&xml, "t"))
        .unwrap_or_default();

    let mut sheet_names: Vec<String> = Vec::new();
    for idx in 0..archive.len() {
        if let Ok(entry) = archive.by_index(idx) {
            let name = entry.name().to_string();
            if name.starts_with("xl/worksheets/sheet") && name.ends_with(".xml") {
                sheet_names.push(name);
            }
        }
    }
    sheet_names.sort();

    let mut sheets_json = Vec::new();
    let mut text_sections = Vec::new();

    for sheet_path in sheet_names {
        let Some(xml) = read_zip_entry_utf8(&mut archive, &sheet_path) else {
            continue;
        };
        let mut rows_out: Vec<Vec<String>> = Vec::new();
        let mut r_pos = 0;
        while let Some(r_rel) = xml[r_pos..].find("<row") {
            let r_start = r_pos + r_rel;
            let Some(r_end_rel) = xml[r_start..].find("</row>") else {
                break;
            };
            let row_xml = &xml[r_start..r_start + r_end_rel + 6];
            let mut row_cells = Vec::new();
            let mut c_pos = 0;
            while let Some(c_rel) = row_xml[c_pos..].find("<c ") {
                let c_start = c_pos + c_rel;
                let Some(c_end_rel) = row_xml[c_start..].find("</c>") else {
                    break;
                };
                let cell_xml = &row_xml[c_start..c_start + c_end_rel + 4];
                let is_shared = cell_xml.contains("t=\"s\"") || cell_xml.contains("t='s'");
                let vals = extract_xml_tag_texts(cell_xml, "v");
                let inline_vals = extract_xml_tag_texts(cell_xml, "t");
                if let Some(raw_v) = vals.first() {
                    if is_shared {
                        if let Ok(idx) = raw_v.trim().parse::<usize>() {
                            row_cells.push(shared_strings.get(idx).cloned().unwrap_or_default());
                        } else {
                            row_cells.push(raw_v.clone());
                        }
                    } else {
                        row_cells.push(raw_v.clone());
                    }
                } else if let Some(iv) = inline_vals.first() {
                    row_cells.push(iv.clone());
                }
                c_pos = c_start + c_end_rel + 4;
            }
            if !row_cells.is_empty() {
                rows_out.push(row_cells);
            }
            r_pos = r_start + r_end_rel + 6;
        }
        let preview_lines: Vec<String> = rows_out.iter().map(|r| r.join("\t")).collect();
        text_sections.push(format!("=== {sheet_path} ===\n{}", preview_lines.join("\n")));
        sheets_json.push(json!({
            "path": sheet_path,
            "row_count": rows_out.len(),
            "rows": rows_out,
        }));
    }

    let text = text_sections.join("\n\n");
    let structured = json!({
        "sheet_count": sheets_json.len(),
        "sheets": sheets_json,
    });
    Ok((text, structured))
}

pub fn extract_pptx(path: &Path) -> Result<(String, Value), ReaderError> {
    let file = File::open(path).map_err(|e| ReaderError::Io(e.to_string()))?;
    let mut archive = ZipArchive::new(file).map_err(|e| ReaderError::Io(e.to_string()))?;

    let mut slide_paths: Vec<String> = Vec::new();
    for idx in 0..archive.len() {
        if let Ok(entry) = archive.by_index(idx) {
            let name = entry.name().to_string();
            if name.starts_with("ppt/slides/slide") && name.ends_with(".xml") {
                slide_paths.push(name);
            }
        }
    }
    slide_paths.sort();

    let mut slides_json = Vec::new();
    let mut text_blocks = Vec::new();
    for (idx, sp) in slide_paths.iter().enumerate() {
        let Some(xml) = read_zip_entry_utf8(&mut archive, sp) else {
            continue;
        };
        let texts = extract_xml_tag_texts(&xml, "a:t");
        let joined = texts.join(" ");
        text_blocks.push(format!("[Slide {}] {}", idx + 1, joined));
        slides_json.push(json!({
            "index": idx + 1,
            "path": sp,
            "runs": texts,
        }));
    }

    let text = text_blocks.join("\n");
    let structured = json!({
        "slide_count": slides_json.len(),
        "slides": slides_json,
    });
    Ok((text, structured))
}

pub fn extract_pdf(path: &Path) -> Result<(String, Value), ReaderError> {
    let doc = lopdf::Document::load(path).map_err(|e| ReaderError::Io(e.to_string()))?;
    let pages = doc.get_pages();
    let page_numbers: Vec<u32> = pages.keys().copied().collect();
    let page_count = page_numbers.len();
    let extracted = doc
        .extract_text(&page_numbers)
        .unwrap_or_default();
    let structured = json!({
        "page_count": page_count,
        "version": doc.version,
    });
    Ok((extracted, structured))
}
