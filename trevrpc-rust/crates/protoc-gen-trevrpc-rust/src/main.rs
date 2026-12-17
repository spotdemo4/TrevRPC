#![forbid(unsafe_code)]

fn main() {
    // `--version` names the release, from Cargo.toml, which bumper keeps current, without reading
    // stdin. protoc runs plugins without arguments.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "--version")
    {
        println!("protoc-gen-trevrpc-rust {}", env!("CARGO_PKG_VERSION"));
        return;
    }

    let stdin = std::io::stdin();
    let stdout = std::io::stdout();

    if let Err(error) = protoc_gen_trevrpc_rust::run_plugin(stdin.lock(), stdout.lock()) {
        eprintln!("protoc-gen-trevrpc-rust: {error}");
        std::process::exit(1);
    }
}
