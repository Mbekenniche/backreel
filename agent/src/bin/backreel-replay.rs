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
    #[arg(long, required_unless_present = "first")]
    at: Option<String>,
    /// With --onto, bring the keyframe to the first consistent point it serves instead:
    /// a keyframe alone is a copy taken while the disk was written.
    #[arg(long, requires = "onto", conflicts_with = "at")]
    first: bool,
    /// File to write the disk to.
    #[arg(long, required_unless_present = "onto", conflicts_with = "onto")]
    out: Option<PathBuf>,
    /// Bring forward the disk an earlier replay left in --out, with only the writes in
    /// between, when the instant is later and the same snapshot serves it. Nothing may
    /// have written to that disk since.
    #[arg(long)]
    update: bool,
    /// Disk that holds a keyframe, a snapshot taken apart from the journal: bring it to
    /// the instant in place, with the writes from --from on.
    #[arg(long, requires_all = ["from", "upto"])]
    onto: Option<PathBuf>,
    /// First write the keyframe may lack: it holds every write before it.
    #[arg(long)]
    from: Option<u64>,
    /// First write the keyframe cannot hold.
    #[arg(long)]
    upto: Option<u64>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let at_ns = args.at.as_deref().map(instant_ns).transpose()?;
    let dir = &args.journal_dir;
    let (disk, r) = match (&args.onto, &args.out, at_ns) {
        (Some(disk), _, at) => {
            let (lo, upto) = (args.from.unwrap(), args.upto.unwrap());
            let r = match at {
                Some(at) => replay::onto(dir, at, disk, lo, upto)?,
                None => replay::onto_first(dir, disk, lo, upto)?,
            };
            (disk, r)
        }
        (None, Some(out), Some(at)) => (out, replay::replay(dir, at, out, args.update)?),
        _ => unreachable!("clap requires --out or --onto, and --at without --onto"),
    };
    let flush = UNIX_EPOCH + Duration::from_nanos(r.flush_ns);
    let what = match at_ns {
        Some(at) => format!(
            "{:.6} s before the instant asked",
            (at - r.flush_ns) as f64 / 1e9
        ),
        None => "the first consistent point of the keyframe".to_string(),
    };
    println!(
        "Disk written to {} as it was at FLUSH #{} ({}), {what}.",
        disk.display(),
        r.flush_seq,
        humantime::format_rfc3339_micros(flush),
    );
    let from = if args.onto.is_some() {
        "The keyframe already there"
    } else if r.updated {
        "The disk already there"
    } else {
        "A copy of the snapshot"
    };
    println!(
        "{from} (from #{}), then {} writes ({} bytes) replayed.",
        r.snapshot_seq, r.writes, r.bytes
    );
    if r.journal_damaged {
        println!("The journal ends on a damaged record, as after a crash: the records after it are ignored.");
    }
    Ok(())
}

/// Reads an instant, in RFC 3339 or "now", in nanoseconds since the epoch.
fn instant_ns(s: &str) -> Result<u64> {
    let at = if s == "now" {
        SystemTime::now()
    } else {
        humantime::parse_rfc3339_weak(s)
            .with_context(|| format!("read {s:?} as an RFC 3339 instant"))?
    };
    Ok(at.duration_since(UNIX_EPOCH)?.as_nanos() as u64)
}
