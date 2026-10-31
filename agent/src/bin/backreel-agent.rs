//! backreel-agent serves a ublk disk over a backing file and journals every write to it.
//!
//! A write goes to the journal (a pwrite at its end, into the page cache) before it goes
//! to the backing file, so the journal always holds at least what the disk holds. The
//! disk declares a volatile write cache and FUA, so the kernel sends FLUSH: the agent
//! then makes the disk and the journal durable, appends a FLUSH marker, makes it durable
//! too, and only then acknowledges. A FUA write is acknowledged the same way.

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("backreel-agent serves a ublk disk: it runs on Linux only");
    std::process::exit(1);
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    agent::main()
}

#[cfg(target_os = "linux")]
mod agent {
    use std::collections::BTreeSet;
    use std::fs::OpenOptions;
    use std::os::unix::io::AsRawFd;
    use std::path::PathBuf;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use anyhow::{Context, Result};
    use backreel_agent::journal::{now_ns, Header, Kind, Writer};
    use backreel_agent::{replay, snapshot};
    use clap::Parser;
    use io_uring::{opcode, squeue, types};
    use libublk::helpers::IoBuf;
    use libublk::io::{UblkDev, UblkQueue};
    use libublk::uring_async::ublk_submit_sqe_async;
    use libublk::{ctrl::UblkCtrl, BufDesc, UblkError, UblkFlags};

    /// Serve a ublk disk over a backing file, and journal every write to it.
    #[derive(Parser)]
    struct Args {
        /// File the disk is stored in.
        #[arg(long)]
        backing: PathBuf,
        /// Directory of the journal and the snapshots.
        #[arg(long)]
        journal_dir: PathBuf,
        /// ublk device id; -1 picks a free one.
        #[arg(long, default_value_t = -1)]
        id: i32,
        /// Interval between two snapshots taken while the disk runs; 0 takes none.
        #[arg(long, default_value = "1h", value_parser = humantime::parse_duration)]
        snapshot_every: Duration,
        /// Serve the disk without journaling, to measure what the journal costs.
        #[arg(long)]
        no_journal: bool,
        /// Queue depth: requests in flight at once.
        #[arg(long, default_value_t = 64)]
        depth: u16,
    }

    /// What the queue thread and the snapshot thread share.
    struct Shared {
        journal: Option<Writer>,
        /// Sequence numbers of the writes taken but not yet completed.
        in_flight: BTreeSet<u64>,
    }

    impl Shared {
        fn next_seq(&self) -> u64 {
            self.journal.as_ref().map_or(0, |j| j.next_seq())
        }

        /// The first write a snapshot started now may miss.
        fn first_unsettled(&self) -> u64 {
            self.in_flight.first().copied().unwrap_or(self.next_seq())
        }
    }

    pub fn main() -> Result<()> {
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
        let args = Args::parse();
        std::fs::create_dir_all(&args.journal_dir)?;
        let backing = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&args.backing)
            .with_context(|| format!("open {}", args.backing.display()))?;
        let size = backing.metadata()?.len();

        let journal = if args.no_journal {
            None
        } else {
            Some(
                Writer::open(&replay::journal_path(&args.journal_dir))
                    .context("open the journal")?,
            )
        };
        // The first snapshot is exact: the disk is not served yet.
        if let Some(j) = &journal {
            if snapshot::list(&args.journal_dir)?.is_empty() {
                let seq = j.next_seq();
                let s = snapshot::take(&args.backing, &args.journal_dir, seq, now_ns, || seq)?;
                log::info!("first snapshot {}", s.path.display());
            }
        }
        let journal_fd = journal.as_ref().map(|j| j.file().as_raw_fd());
        let shared = Arc::new(Mutex::new(Shared {
            journal,
            in_flight: BTreeSet::new(),
        }));

        if !args.no_journal && !args.snapshot_every.is_zero() {
            let (shared, backing_path, dir, every) = (
                shared.clone(),
                args.backing.clone(),
                args.journal_dir.clone(),
                args.snapshot_every,
            );
            let mut last = snapshot::list(&dir)?.last().map(|s| s.upto);
            std::thread::spawn(move || loop {
                std::thread::sleep(every);
                let (seq, next) = {
                    let s = shared.lock().unwrap();
                    (s.first_unsettled(), s.next_seq())
                };
                // Nothing reached the journal since the last snapshot: it still serves.
                if last == Some(next) {
                    continue;
                }
                let upto = || shared.lock().unwrap().next_seq();
                match snapshot::take(&backing_path, &dir, seq, now_ns, upto) {
                    Ok(s) => {
                        log::info!(
                            "snapshot from #{} to #{} in {} ms",
                            s.seq,
                            s.upto,
                            (s.finished_ns - s.started_ns) / 1_000_000
                        );
                        last = Some(s.upto);
                    }
                    Err(e) => log::error!("snapshot failed: {e}"),
                }
            });
        }

        let ctrl = libublk::ctrl::UblkCtrlBuilder::default()
            .name("backreel")
            .id(args.id)
            .nr_queues(1)
            .depth(args.depth)
            .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
            .build()?;
        // The handler runs on a thread of its own, and libublk keeps one control ring
        // per thread: it stops the disk through a handle of its own.
        let id = ctrl.dev_info().dev_id as i32;
        ctrlc::set_handler(move || match UblkCtrl::new_simple(id) {
            Ok(c) => {
                let _ = c.kill_dev();
            }
            Err(e) => log::error!("stop the disk: {e}"),
        })?;

        let backing_fd = backing.as_raw_fd();
        let init = move |dev: &mut UblkDev| {
            let tgt = &mut dev.tgt;
            // Fixed file 1: the backing file; fixed file 2: the journal.
            let n = tgt.nr_fds as usize;
            tgt.fds[n] = backing_fd;
            tgt.nr_fds += 1;
            if let Some(fd) = journal_fd {
                tgt.fds[n + 1] = fd;
                tgt.nr_fds += 1;
            }
            tgt.dev_size = size;
            tgt.params = libublk::sys::ublk_params {
                types: libublk::sys::UBLK_PARAM_TYPE_BASIC,
                basic: libublk::sys::ublk_param_basic {
                    // A volatile cache and FUA, so that the kernel sends FLUSH and FUA.
                    attrs: libublk::sys::UBLK_ATTR_VOLATILE_CACHE | libublk::sys::UBLK_ATTR_FUA,
                    logical_bs_shift: 9,
                    physical_bs_shift: 12,
                    io_opt_shift: 12,
                    io_min_shift: 9,
                    max_sectors: dev.dev_info.max_io_buf_bytes >> 9,
                    dev_sectors: size >> 9,
                    ..Default::default()
                },
                ..Default::default()
            };
            Ok(())
        };
        let q_shared = shared.clone();
        let journaled = !args.no_journal;
        ctrl.run_target(
            init,
            move |qid, dev: &_| queue(qid, dev, q_shared.clone(), journaled),
            |c: &UblkCtrl| c.dump(),
        )?;
        // Keep the backing file open until the disk is gone.
        drop(backing);
        Ok(())
    }

    fn queue(qid: u16, dev: &UblkDev, shared: Arc<Mutex<Shared>>, journaled: bool) {
        let q = Rc::new(UblkQueue::new(qid, dev).unwrap());
        let exe = Rc::new(smol::LocalExecutor::new());
        let mut tasks = Vec::new();
        for tag in q.tags() {
            let (q, shared) = (q.clone(), shared.clone());
            tasks.push(exe.spawn(async move {
                match io_task(&q, tag, &shared, journaled).await {
                    Err(UblkError::QueueIsDown) | Ok(()) => {}
                    Err(e) => log::error!("io task {tag}: {e}"),
                }
            }));
        }
        let exe2 = exe.clone();
        smol::block_on(exe.run(async move {
            let run_ops = || while exe2.try_tick() {};
            let done = || tasks.iter().all(|t| t.is_finished());
            if let Err(e) = libublk::wait_and_handle_io_events(&q, Some(20), run_ops, done).await {
                log::error!("io events: {e}");
            }
        }));
    }

    async fn io_task(
        q: &UblkQueue<'_>,
        tag: u16,
        shared: &Mutex<Shared>,
        journaled: bool,
    ) -> Result<(), UblkError> {
        let mut buf = IoBuf::<u8>::new(q.dev.dev_info.max_io_buf_bytes as usize);
        q.submit_io_prep_cmd(tag, BufDesc::Slice(buf.as_slice()), 0, Some(&buf))
            .await?;
        loop {
            let res = handle(q, tag, buf.as_mut_slice(), shared, journaled).await;
            q.submit_io_commit_cmd(tag, BufDesc::Slice(buf.as_slice()), res)
                .await?;
        }
    }

    async fn submit(sqe: squeue::Entry) -> i32 {
        ublk_submit_sqe_async(sqe, libublk::UblkUringData::Target as u64)
            .await
            .unwrap_or(-libc::EIO)
    }

    fn datasync(fixed: u32) -> squeue::Entry {
        opcode::Fsync::new(types::Fixed(fixed))
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .flags(squeue::Flags::FIXED_FILE)
    }

    async fn handle(
        q: &UblkQueue<'_>,
        tag: u16,
        buf: &mut [u8],
        shared: &Mutex<Shared>,
        journaled: bool,
    ) -> i32 {
        let iod = q.get_iod(tag);
        let op = iod.op_flags & 0xff;
        let fua = iod.op_flags & libublk::sys::UBLK_IO_F_FUA != 0;
        let off = iod.start_sector << 9;
        let bytes = iod.nr_sectors << 9;
        match op {
            libublk::sys::UBLK_IO_OP_READ => {
                let sqe = opcode::Read::new(types::Fixed(1), buf.as_mut_ptr(), bytes)
                    .offset(off)
                    .build()
                    .flags(squeue::Flags::FIXED_FILE);
                submit(sqe).await
            }
            libublk::sys::UBLK_IO_OP_WRITE => {
                let mut seq = None;
                if journaled {
                    let mut s = shared.lock().unwrap();
                    let j = s.journal.as_mut().unwrap();
                    let n = j.take_seq();
                    let h = Header {
                        kind: Kind::Write,
                        seq: n,
                        time_ns: now_ns(),
                        offset: off,
                        len: bytes,
                    };
                    if j.append(&h, &buf[..bytes as usize]).is_err() {
                        return -libc::EIO;
                    }
                    s.in_flight.insert(n);
                    seq = Some(n);
                }
                let sqe = opcode::Write::new(types::Fixed(1), buf.as_ptr(), bytes)
                    .offset(off)
                    .build()
                    .flags(squeue::Flags::FIXED_FILE);
                let mut res = submit(sqe).await;
                if res >= 0 && fua {
                    let r = flush(shared, journaled).await;
                    if r < 0 {
                        res = r;
                    }
                }
                if let Some(n) = seq {
                    shared.lock().unwrap().in_flight.remove(&n);
                }
                res
            }
            libublk::sys::UBLK_IO_OP_FLUSH => flush(shared, journaled).await,
            _ => -libc::EINVAL,
        }
    }

    /// Makes the disk and the journal durable, then records the point with a FLUSH
    /// marker made durable too.
    async fn flush(shared: &Mutex<Shared>, journaled: bool) -> i32 {
        let r = submit(datasync(1)).await;
        if r < 0 || !journaled {
            return r;
        }
        let r = submit(datasync(2)).await;
        if r < 0 {
            return r;
        }
        {
            let mut s = shared.lock().unwrap();
            let j = s.journal.as_mut().unwrap();
            let seq = j.take_seq();
            let h = Header {
                kind: Kind::Flush,
                seq,
                time_ns: now_ns(),
                offset: 0,
                len: 0,
            };
            if j.append(&h, &[]).is_err() {
                return -libc::EIO;
            }
        }
        submit(datasync(2)).await
    }
}
