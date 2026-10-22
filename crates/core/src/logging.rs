/// Install a `tracing` subscriber filtered by `FG_LOG` (default `warn`). Safe to call twice.
pub fn init_logging() {
    // Lance warns on every `DataReplacement` commit, which every cell write is.
    let filter = tracing_subscriber::EnvFilter::try_from_env("FG_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"))
        .add_directive(
            "lance_table::transaction::manifest_build=error"
                .parse()
                .expect("a valid directive"),
        );
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}
