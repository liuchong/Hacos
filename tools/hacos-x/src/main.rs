//! Repository-pinned `cargo-x` workspace task runner entry point.

fn main() {
    match cargo_x::run_os(std::env::args_os().skip(1)) {
        Ok(0) => {}
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
    }
}
