use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::Parser;
use pmkt_capture_convert::{ConvertOptions, convert_files, convert_session};

#[derive(Debug, Parser)]
#[command(
    name = "pmkt-capture-convert",
    about = "Convert verified pmkt raw WebSocket captures into 4-table Zstd Parquet"
)]
struct Cli {
    /// Path to a raw capture session directory containing sealed chunks and manifests.
    #[arg(long, conflicts_with = "input")]
    session: Option<PathBuf>,

    /// One or more standalone raw capture files (.jsonl, .jsonl.gz, .jsonl.zst).
    #[arg(long, short = 'i', conflicts_with = "session")]
    input: Vec<PathBuf>,

    /// Output directory for Parquet tables and conversion_summary.json.
    #[arg(long, short = 'o')]
    out: PathBuf,

    /// Skip SHA-256 and sequence verification when reading a session directory.
    #[arg(long)]
    no_verify: bool,

    /// Retain Polymarket per-update `hash` strings inside the `extra` JSON column.
    #[arg(long)]
    keep_hashes: bool,

    /// Keep receipt order in book_updates instead of sorting each row group by market_id.
    #[arg(long)]
    no_sort: bool,

    /// Zstd compression level (1-22, default 3).
    #[arg(long, default_value_t = 3)]
    zstd_level: i32,

    /// Target rows per Parquet row group (default 250000).
    #[arg(long, default_value_t = 250_000)]
    row_group_rows: usize,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let opts = ConvertOptions {
        verify: !cli.no_verify,
        keep_hashes: cli.keep_hashes,
        sort_book_updates: !cli.no_sort,
        zstd_level: cli.zstd_level,
        row_group_rows: cli.row_group_rows,
        write_summary: true,
    };
    let summary = if let Some(session) = cli.session {
        convert_session(&session, &cli.out, &opts)?
    } else if !cli.input.is_empty() {
        convert_files(&cli.input, &cli.out, &opts)?
    } else {
        bail!("provide either --session <DIR> or one or more --input <FILE>");
    };
    println!("{}", serde_json::to_string_pretty(&summary)?);
    Ok(())
}
