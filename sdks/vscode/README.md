# Hacos VS Code Extension

A Visual Studio Code extension written in **Eliscript** (`sdks/vscode/src/extension.eli`) that integrates [Hacos](https://github.com/liuchong/Hacos) directly into your editor workflow.

## Prerequisites

This extension works with the [Hacos CLI (`hacos`)](https://github.com/liuchong/Hacos) and `hacosd` daemon on your system. See the [Hacos quick start](../../docs/guide/01-introduction.md) for setup instructions.

## Features

- **Quick Launch**: Use `Cmd+Esc` (macOS) or `Ctrl+Esc` (Windows/Linux) to open Hacos in a split terminal view, or focus an existing Hacos terminal session (`HACOS_CALLER="vscode"`).
- **New Session**: Use `Cmd+Shift+Esc` (macOS) or `Ctrl+Shift+Esc` (Windows/Linux) to start a new Hacos terminal session.
- **Context Awareness**: Automatically share your current selection or active editor tab with Hacos.
- **File Reference Shortcuts**: Use `Cmd+Option+K` (macOS) or `Alt+Ctrl+K` (Linux/Windows) to insert file references such as `@File#37-42`.

## Development

From the repository root:

```sh
# Install UI workspace dependencies (includes eliscript compiler)
bun install

# Check compilation of sdks/vscode/src/extension.eli without emitting dist artifacts
cargo --offline x lint-vscode

# Build standalone extension bundle into sdks/vscode/dist/extension.mjs
bun run --cwd sdks/vscode compile

# Run VS Code extension Eliscript unit tests
bun run --cwd sdks/vscode test
```

You can also open `sdks/vscode` in VS Code and run **Developer: Install Extension from Location...** after building `sdks/vscode/dist/extension.mjs` (or reload the Extension Development Host with **Developer: Reload Window**).

## Support

If you encounter issues or have feedback, please create an issue at https://github.com/liuchong/Hacos/issues.
