# Lark Emoji 128x128 3D Vector Asset Pack

128x128 vector emoji pack (190 SVG assets) mapped 1:1 to Feishu/Lark `emoji_type` tokens and inline bracket aliases via `ui/kit/src/lark-emoji/catalog.eli`.

- SVG files contain part animations and respect reduced motion. The renderer uses the same art without motion for inline images.
- Files: `<assetId>.svg`, `ui/kit/src/lark-emoji/catalog-entries.json`, and generated `ui/kit/src/lark-emoji/svg-data.json`
- Regenerate with: `bun run --cwd ui gen:emoji`
