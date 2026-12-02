# RFC 0001: `elx` Pure Core DOM Framework Architecture and `.elx` Mixed Templates

- **Status**: Draft
- **License**: Zero Public License (0PL) Version 1.0 (`https://license.pub/0pl/`)

---

## 1. Motivation & Design Goal

Eliscript needs a dedicated, clean DOM UI framework comparable in engineering depth to React, Vue, and Angular—without baking host bridges or application plumbing into the framework core. `elx` focuses exclusively on three foundational responsibilities:

1. **Reactive Core (`@elx/core`)**: Glitch-free lazy push-pull dependency tracking driven by Eliscript's persistent immutable collections, `state-cell`, `transients`, and `with-async-scope`;
2. **DOM Engine (`@elx/dom`)**: Whole-subtree static HTML/SVG `<template>` cloning, path-walked slot bindings, LIS minimal-move keyed list reconciliation, and isolated `mount` / `dispose`;
3. **`.elx` Compiler (`@elx/compiler`)**: Native Eliscript S-expression + angle-bracket mixed-template lowering with lazy reactive component props, compile-time checks, and Source Map v3.

### Scope Discipline & Explicit Non-Goals

Everything outside core reactivity, DOM rendering, and `.elx` compilation stays in consuming applications or separate companion repositories until proven truly universal:
- Desktop/host runtime bridges, native file/window wrappers, and IPC adapters;
- Network, RPC, or service-specific protocol clients;
- Build-tool / bundler plugins and application-specific widget suites or state utilities.

---

## 2. Modern Comparative Survey: React, Vue, Angular

### 2.1 React
- **Adopt**:
  - Composable functional components (`(props)` in → reactive view out) and explicit unidirectional data flow;
  - Inline mixed-template ergonomics (`.elx` parallels `.jsx`/`.tsx` readability so UI structure lives alongside logic);
  - Declarative `<ErrorBoundary>` and async cancellation/resource boundaries.
- **Avoid**:
  - Runtime hook call-order fragility (`if`/loop restrictions) and manual dependency arrays (`useEffect`/`useMemo`);
  - Top-down full component re-execution and Virtual DOM tree diffing overhead on localized updates.

### 2.2 Vue
- **Adopt**:
  - Automatic fine-grained dependency tracking with zero manual dependency arrays;
  - Progressive authoring ergonomics (minimal boilerplate for simple widgets, composable structure for complex screens);
  - Compile-time separation of static templates from dynamic patches.
- **Avoid**:
  - Mutable JavaScript `Proxy` wrappers and `reactive` vs `ref` `.value` split-brain semantics;
  - Hidden in-place mutations that corrupt structural identity across snapshots or worker/host serialization.

### 2.3 Angular
- **Adopt**:
  - Hierarchical Dependency Injection (`createContext` / `provide` / `inject`), enabling clean environment scoping and test doubles without polluting framework internals with host-specific code;
  - Ahead-of-time static template diagnostics and deterministic lifecycle teardown scopes;
  - Glitch-free lazy push-pull signal graph scheduling (topological clean/check/dirty states).
- **Avoid**:
  - Class/decorator/`NgModule` ceremony and global monkey-patching (`Zone.js`).

### 2.4 Synthesis Matrix

| Concern | Traditional Pitfall | `elx` Architecture |
|---|---|---|
| State Representation | Mutable objects / `Proxy` wrappers | **Eliscript persistent immutable values in `state-cell`** |
| Signal Scheduling | Eager `effect`-based push or stale VDOM re-renders | **Glitch-free lazy push-pull topological graph** |
| Equality Short-Circuit | Deep equality or manual memoization | **$O(1)$ `identical?` structural-sharing short-circuit** |
| Template Compilation | Per-element helpers or full VDOM allocation | **Whole-subtree `<template>` hoisting + DOM path traversal** |
| Component Props | Eagerly evaluated prop snapshots | **Getter-wrapped reactive props preserving fine-grained tracking** |
| Keyed Lists | Brute-force teardown or unkeyed index patching | **Longest Increasing Subsequence (LIS) minimal DOM moves** |
| Async Teardown | Manual `AbortController` cleanup per effect | **Scoped cancellation via Eliscript `with-async-scope`** |

---

## 3. Core Engineering Standards

### 3.1 `@elx/core` — Glitch-Free Lazy Push-Pull Over Persistent Immutability

1. **Lazy Push-Pull Propagation**:
   - Writing a `signal` (or updating a `state-cell`) marks downstream `computed` nodes `DIRTY` / `CHECK` without computing unread branches eagerly.
   - `computed` nodes recompute lazily on read in topological dependency order, guaranteeing zero diamond glitches (`A -> B`, `A -> C`, `B + C -> D` computes `D` at most once with consistent `B` and `C`).
2. **$O(1)$ Structural-Sharing Short-Circuiting**:
   - Derived selectors over Eliscript HAMT maps/vectors or `cl-defstruct-persistent` records compare previous vs next handles via `identical?` in $O(1)$ time, stopping unaffected downstream subscribers immediately.
3. **Zero-GC Batching via `transients`**:
   - `(batch ...)` defers effect flushing to the outermost transaction boundary and integrates naturally with Eliscript persistent-to-transient transforms before freezing immutable state snapshots.
4. **Structured Cancellation & Minimal DI**:
   - `createRoot` / `onCleanup` bind child scopes to Eliscript `with-async-scope` so disposal aborts pending async operations automatically.
   - `createContext`, `provide`, and `inject` form a tiny lexical/tree context mechanism without coupling `@elx/core` to any specific host platform.

### 3.2 `@elx/dom` — Solid DOM Mechanics

A real DOM framework must handle edge cases rigorously:
- **Whole-Subtree Cloning**: Static HTML and SVG markup merges into a single `document.createElement("template")` skeleton per static region (`isSvg` wraps inside `<svg>...</svg>` so namespace elements initialize cleanly); dynamic bindings traverse via compiled `firstChild` / `nextSibling` hops.
- **Attribute vs Property Semantics**: Distinguish DOM properties (`value`, `checked`, `selected`, `disabled`, `indeterminate`) from HTML/SVG attributes (`setAttribute` / `removeAttribute`), including `xlink` or SVG camel/kebab attributes.
- **Non-Destructive `class` and Incremental `style`**: Merge dynamic class lists/maps alongside compiler-hoisted static classes rather than clobbering `el.className`; patch individual changed CSS properties instead of resetting full `style` strings.
- **Event Delegation, `ref`, and `onMount`**: Shared delegated listeners for high-frequency events plus direct listeners for non-bubbling events, element `ref` binding, post-attach `onMount` callbacks, and clean listener teardown on `dispose()`.
- **LIS Minimal-Move Keyed `<For>`**: Maintain per-key reactive item/index signals and owned child scopes; compute Longest Increasing Subsequence over retained keys to move the minimum number of DOM nodes without recreating untouched elements.
- **Isolated Embedding (`mount` / `dispose`)**:
  - `mount(Root, container, opts)` returns `{ update, dispose }`.
  - `dispose()` tears down all effects, event listeners, portals, context scopes, and removes only owned DOM nodes without disturbing sibling elements in `container`.

### 3.3 `@elx/compiler` — Native Eliscript `.elx` Compilation

1. **S-Expression Safe Parsing**: Recognize markup in Eliscript expression positions (`<tag ...>...</tag>`, self-closing `<Tag />`, fragments `<>...</>`) while leaving prefix Lisp comparisons `(< a b)` and `(<= x y)` strictly untouched.
2. **Whole-Subtree Static Merging**: Merge contiguous static elements, attributes, text nodes, and SVG subtrees into a single hoisted `<template>` string with deterministic path indices for dynamic children, classes, events, and attributes.
3. **Reactive Component Props**: Compile dynamic component attributes (`<Child value={(sig)} />`) into lazy getter thunks so reading `props.value` inside `Child` tracks fine-grained signal updates without re-executing `Parent` or `Child`.
4. **Accurate Diagnostics & Source Map v3**: Report unclosed tags, mismatched closing tags, or invalid expressions with `.elx` file line/column positions and generate VLQ Source Map v3 mappings cleanly chained through Eliscript output.

---

## 4. Implementation Roadmap

`elx` implements its three core packages (`@elx/core`, `@elx/dom`, and `@elx/compiler`) natively in Eliscript with direct parity to Eliscript's persistent immutable runtime primitives and structured async cancellation scopes.
