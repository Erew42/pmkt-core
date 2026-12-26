use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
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

    /// One or more standalone raw capture files (.jsonl, .jsonl.gz, .jsonl.zst, .pmktpack).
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

    /// Zstd compression level (1-22, default 3).
    #[arg(long, default_value_t = 3)]
    zstd_level: i32,

    /// Target rows per Parquet row group (default 250000).
    #[arg(long, default_value_t = 250_000)]
    row_group_rows: usize,

    /// Chunks per output part when converting a session (default 60, about an hour).
    #[arg(long, default_value_t = 60)]
    part_chunks: usize,

    /// Convert only the markets in this file: one Polymarket condition ID or Kalshi market
    /// ticker per line.
    #[arg(long)]
    markets: Option<PathBuf>,
}

fn read_markets(path: &Path) -> Result<BTreeSet<String>> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    // Windows PowerShell starts UTF-8 files with a byte order mark.
    let text = text.trim_start_matches('\u{feff}');
    let markets: BTreeSet<String> = text.split_whitespace().map(str::to_owned).collect();
    if markets.is_empty() {
        bail!("{}: no markets listed", path.display());
    }
    Ok(markets)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let opts = ConvertOptions {
        verify: !cli.no_verify,
        keep_hashes: cli.keep_hashes,
        zstd_level: cli.zstd_level,
        row_group_rows: cli.row_group_rows,
        part_chunks: cli.part_chunks,
        markets: cli.markets.as_deref().map(read_markets).transpose()?,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_market_list_written_by_windows_powershell() {
        let file = tempfile::NamedTempFile::new().unwrap();
        fs::write(file.path(), "\u{feff}KXA-1\r\nKXB-1\r\n").unwrap();
        let markets = read_markets(file.path()).unwrap();
        assert_eq!(Vec::from_iter(markets), ["KXA-1", "KXB-1"]);
        fs::write(file.path(), "\u{feff}\r\n").unwrap();
        assert!(read_markets(file.path()).is_err());
    }
}
