//! backreel-replay rebuilds a disk as it was at an instant, from the snapshots and the
//! journal that backreel-agent wrote.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use backreel_agent::replay;
use clap::Parser;

/// Rebuild a disk as it was at an instant.
#[derive(Parser)]
struct Args {
    /// Directory of the journal and the snapshots.
    #[arg(long)]
    journal_dir: PathBuf,
    /// Instant, in RFC 3339 (2026-10-31T14:32:07.250Z), or "now".
    #[arg(long)]
    at: String,
    /// File to write the disk to.
    #[arg(long)]
    out: PathBuf,
    /// Bring forward the disk an earlier replay left in --out, with only the writes in
    /// between, when the instant is later and the same snapshot serves it. Nothing may
    /// have written to that disk since.
    #[arg(long)]
    update: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let at = if args.at == "now" {
        SystemTime::now()
    } else {
        humantime::parse_rfc3339_weak(&args.at)
            .with_context(|| format!("read {:?} as an RFC 3339 instant", args.at))?
    };
    let at_ns = at.duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let r = replay::replay(&args.journal_dir, at_ns, &args.out, args.update)?;
    let flush = UNIX_EPOCH + Duration::from_nanos(r.flush_ns);
    println!(
        "Disk written to {} as it was at FLUSH #{} ({}), {:.6} s before the instant asked.",
        args.out.display(),
        r.flush_seq,
        humantime::format_rfc3339_millis(flush),
        (at_ns - r.flush_ns) as f64 / 1e9
    );
    let from = if r.updated {
        "The disk already there"
    } else {
        "A copy of the snapshot"
    };
    println!(
        "{from} (from snapshot #{}), then {} writes ({} bytes) replayed.",
        r.snapshot_seq, r.writes, r.bytes
    );
    if r.journal_damaged {
        println!("The journal ends on a damaged record, as after a crash: the records after it are ignored.");
    }
    Ok(())
}
