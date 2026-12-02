# Third-Party Notices

This repository incorporates or builds upon third-party open-source software under their respective licenses.

## Eliscript & Elide
- **Eliscript** (`eliscript` `0.1.4`, `ui/package.json`): Licensed under **GNU General Public License v3.0 or later (`GPL-3.0-or-later`)** together with the **Eliscript Runtime Library Exception v1.0** (`COPYING.RUNTIME` in the upstream `eliscript` package). When independent modules are combined or bundled with covered Eliscript runtime/stdlib/browser code and compiled via an Eligible Compilation Process, `COPYING.RUNTIME` permits distributing the resulting Target Code under the application's license (`1PL-1.0`), while any modifications to Eliscript itself remain under `GPL-3.0-or-later`. Web (`ui/dist/`), Mobile (`ui/dist-mobile/`), and VS Code (`sdks/vscode/dist/` & `.vsix`) distribution bundles include `LICENSE` and `THIRD_PARTY_NOTICES.md`.
- **Elide UI primitives** (`ui/elide/`): Licensed under the Zero Public License (**`0PL-1.0`**, see [`ui/elide/LICENSE`](ui/elide/LICENSE)).

## Rust Workspace Crates
- Built on open-source Rust crates enumerated in [`Cargo.toml`](Cargo.toml) and [`Cargo.lock`](Cargo.lock) (including `cargo-x`, `tokio`, `axum`, `tao`, `wry`, `muda`, `tray-icon`, `ratatui`, `crossterm`, `rusqlite`, `sqlx`, `resvg`, `tiny-skia`, `lopdf`, `gix`, `reqwest`, and `octocrab`) under their respective MIT, Apache-2.0, BSD, or dual MIT/Apache-2.0 licenses as recorded in each crate's manifest and package metadata.

## Capacitor Mobile Runtime
- Android and iOS Capacitor runtime packages (`@capacitor/core`, `@capacitor/app`, `@capacitor/haptics`, `@capacitor/network`, `@capacitor/preferences`, `@capacitor/push-notifications`, `@capacitor/android`, `@capacitor/ios`, `@capacitor/cli`): MIT License (see each package's `LICENSE` file in installed dependencies).

## Gradle Wrapper
- Committed Android build wrapper (`mobile/android/gradlew`, `mobile/android/gradlew.bat`, `mobile/android/gradle/wrapper/gradle-wrapper.jar`): Apache License 2.0 (`Apache-2.0`, Copyright the original authors of Gradle, as declared in [`mobile/android/gradlew`](mobile/android/gradlew)).
