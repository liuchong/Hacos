# elide

An Eliscript-native, fine-grained, persistent-immutable DOM UI framework and mixed-template format (`.elx`).

`elide` compiles declarative `.elx` inline templates directly into whole-subtree static DOM clones and surgical reactive bindings powered by Eliscript's persistent collections, `state-cell`, `transients`, and structured `with-async-scope` cancellation—without Virtual DOM diffing, mutable Proxy traps, or external UI runtime dependencies.

## Core Packages (`ui/elide/packages/`)

1. **`elide/core`** — Glitch-free lazy push-pull reactive signal graph built over Eliscript's `state-cell` and persistent collections ($O(1)$ `identical?` structural-sharing short-circuiting), `batch` + `transients`, `createRoot` / `onCleanup` bound to `with-async-scope`, and hierarchical `createContext` / `provide` / `inject`.
2. **`elide/dom`** — Whole-subtree static `<template>` cloning with compiled path-indexed DOM traversal, non-destructive static/dynamic `class` merging, incremental `style`, strict attribute vs DOM property semantics, SVG namespace handling, event delegation, `ref` / `onMount`, LIS minimal-move keyed `<For>`, `<Show>`, `<Switch>`, `<Portal>`, `<ErrorBoundary>`, and isolated `mount` / `dispose`.
3. **`elide/compiler`** — Eliscript S-expression + `.elx` mixed-template parser (preserving Lisp forms such as `(< a b)` and `(<= x y)`), whole-subtree static hoisting, lazy reactive getter props, compile-time template diagnostics, and **Source Map v3**.
4. **`elide/router`** — Pure Eliscript client router supporting history stack, static/`:param`/`*wildcard` routes, query parsing, navigation guards, `<Route>`/`<Link>`, and `hacos://` deep-link matching.
5. **`elide/virtual`** — Dynamic-height virtualized scroll container keeping large timelines bounded to minimal visible DOM rows.
6. **`elide/overlay`** — Native `<dialog>` & Popover primitives (`Dialog`, `Drawer`, `Menu`, `Select`, `Tooltip`, `ToastHost`, `Tabs`) with ARIA keyboard focus trapping.

## Quickstart

From the repository root:

```bash
bun install

# Build all 6 elide packages (core, dom, compiler, router, virtual, overlay)
bun ui/run.mjs ui/build/elide-build.eli

# Run elide unit and DOM integration tests
bun ui/run.mjs ui/build/test-runner.eli ui/elide/tests

# Lint all .eli / .elx sources across the workspace
bun ui/run.mjs ui/build/lint-elx.eli
```

## Example `.elx` Component

```lisp
(module app.counter
  (import "elide/core" signal computed)
  (import "elide/dom" Show mount)

  (defun Counter (props)
    (let* ((pair (signal (or (get props :initial) 0)))
           (count (js-nth 0 pair))
           (set-count (js-nth 1 pair))
           (doubled (computed (lambda () (* (funcall count) 2)))))
      <div class="counter">
        <span>{(str "Count: " (funcall count) " (x2 = " (funcall doubled) ")")}</span>
        <Show when={(> (funcall count) 0)}>
          <span class="badge">Positive</span>
        </Show>
        <button type="button" onClick={(lambda (_ev) (funcall set-count (1+ (funcall count))))}>
          Increment
        </button>
      </div>))

  (export Counter))
```

Compile `.elx` sources to Eliscript/JavaScript via `elide/compiler`:

```js
import { compileElx, compileElxToJs } from "elide/compiler"
import * as eliCompiler from "eliscript/compiler"

const { javascript, sourceMap } = compileElxToJs(source, "counter.elx", eliCompiler)
```

## Documentation

- Architecture RFC: [docs/rfc/0001-elx-design.md](docs/rfc/0001-elx-design.md)
- UI Design & Token Architecture: [../../docs/design/05-ui-applications-and-asset-standards.md](../../docs/design/05-ui-applications-and-asset-standards.md)

## License

Released under the **Zero Public License (0PL) Version 1.0** (`https://license.pub/0pl/`). See [LICENSE](LICENSE).
