//! backreel-agent serves a ublk disk over a backing file and journals every write to it.
//!
//! A write goes to the journal and to the backing file at once, through io_uring, its
//! record at a place reserved at the end of the journal. It is acknowledged once its
//! record and every record before it are in the journal: whatever a crash leaves out of
//! the journal was never acknowledged, and the kernel gives it again to the agent that
//! takes over. The disk declares a volatile write cache and FUA, so the kernel sends
//! FLUSH: the agent then appends a FLUSH marker, makes the disk and the journal durable,
//! and only then acknowledges. A FUA write is acknowledged the same way.
//!
//! The disk outlives the agent: when the agent dies, the kernel holds the I/O of the
//! disk, and an agent started with --recover takes the disk over and gets the requests
//! the dead one left unfinished again. A clean stop ends the journal with a STOP marker.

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
    use std::collections::{BTreeMap, BTreeSet};
    use std::ffi::CString;
    use std::fs::OpenOptions;
    use std::io;
    use std::os::unix::io::AsRawFd;
    use std::path::PathBuf;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use anyhow::{Context, Result};
    use backreel_agent::journal::{self, now_ns, Header, Kind, Writer};
    use backreel_agent::{replay, snapshot};
    use clap::Parser;
    use event_listener::Event;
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
        /// Take over the disk --id from an agent that died, without the disk going away.
        #[arg(long)]
        recover: bool,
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
        /// The records taken but not yet settled: sequence number, and where the record
        /// starts in the journal. A write settles once acknowledged, a FLUSH marker once
        /// in the journal.
        in_flight: BTreeMap<u64, u64>,
        /// The records whose place is reserved but that are not in the journal yet.
        unwritten: BTreeSet<u64>,
        /// The last FLUSH marker made durable, with every record before it: where it
        /// starts in the journal, and its sequence number.
        durable: Option<(u64, u64)>,
    }

    impl Shared {
        fn next_seq(&self) -> u64 {
            self.journal.as_ref().map_or(0, |j| j.next_seq())
        }

        /// The first write a snapshot started now may miss, and where its record starts.
        fn first_unsettled(&self) -> (u64, u64) {
            let end = self.journal.as_ref().map_or(0, |j| j.end());
            self.in_flight
                .first_key_value()
                .map_or((self.next_seq(), end), |(&seq, &at)| (seq, at))
        }
    }

    /// Moves the agent to a mount namespace of its own, where no filesystem on a ublk disk
    /// is mounted. The agent serves the I/O of its disk, so a mount of it held by the agent
    /// could only be released by I/O that the agent, exiting, no longer serves (libublk's
    /// mount namespace caveat). An agent that takes over a disk in use would otherwise
    /// carry its mount along. Must run before any thread starts: threads keep the
    /// namespace they were started in.
    fn own_mount_namespace() -> Result<()> {
        let check = |r: libc::c_int, what: &str| -> Result<()> {
            anyhow::ensure!(r == 0, "{what}: {}", io::Error::last_os_error());
            Ok(())
        };
        let root = CString::new("/")?;
        // SAFETY: plain system calls, with valid C strings or null pointers.
        unsafe {
            check(
                libc::unshare(libc::CLONE_NEWNS),
                "unshare the mount namespace",
            )?;
            // Private first, or the unmounts below would reach the other namespaces.
            let flags = libc::MS_REC | libc::MS_PRIVATE;
            check(
                libc::mount(
                    std::ptr::null(),
                    root.as_ptr(),
                    std::ptr::null(),
                    flags,
                    std::ptr::null(),
                ),
                "make the mounts private",
            )?;
        }
        let info = std::fs::read_to_string("/proc/self/mountinfo")?;
        // Deepest first: the mount points come after the mounts they sit on.
        for line in info.lines().rev() {
            let Some((left, right)) = line.split_once(" - ") else {
                continue;
            };
            let on_ublk = right
                .split_whitespace()
                .nth(1)
                .is_some_and(|src| src.starts_with("/dev/ublkb"));
            let Some(target) = left.split_whitespace().nth(4) else {
                continue;
            };
            if on_ublk {
                let target = CString::new(unescape(target))?;
                // SAFETY: a valid C string.
                if unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) } != 0 {
                    log::warn!("unmount {target:?}: {}", io::Error::last_os_error());
                }
            }
        }
        Ok(())
    }

    /// Decodes the octal escapes of /proc/self/mountinfo, such as \040 for a space.
    fn unescape(s: &str) -> Vec<u8> {
        let b = s.as_bytes();
        let mut out = Vec::with_capacity(b.len());
        let mut i = 0;
        while i < b.len() {
            let octal = b
                .get(i + 1..i + 4)
                .filter(|d| b[i] == b'\\' && d.iter().all(|c| (b'0'..=b'7').contains(c)));
            match octal {
                Some(d) => {
                    out.push(d.iter().fold(0u8, |n, c| n * 8 + (c - b'0')));
                    i += 4;
                }
                None => {
                    out.push(b[i]);
                    i += 1;
                }
            }
        }
        out
    }

    pub fn main() -> Result<()> {
        let args = Args::parse();
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
        own_mount_namespace()?;
        if args.recover {
            anyhow::ensure!(
                args.id >= 0,
                "--recover takes the --id of the disk to take over"
            );
            // Waits, up to 30 s, until the kernel has let go of the agent that died: only
            // then is nothing left writing to the journal.
            UblkCtrl::new_simple(args.id)?.start_user_recover()?;
            log::info!("taking over disk {}", args.id);
        }
        std::fs::create_dir_all(&args.journal_dir)?;
        let backing = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&args.backing)
            .with_context(|| format!("open {}", args.backing.display()))?;
        let size = backing.metadata()?.len();

        let journal_path = replay::journal_path(&args.journal_dir);
        let journal = if args.no_journal {
            None
        } else {
            let started = Instant::now();
            // Read from the last durable FLUSH marker written down, or else from the last
            // snapshot: a takeover stays short however long the journal grows.
            let mut starts: Vec<_> = journal::read_position(&journal_path).into_iter().collect();
            starts.extend(
                snapshot::list(&args.journal_dir)?
                    .last()
                    .map(|s| (s.offset, s.seq)),
            );
            let j = Writer::open_from(&journal_path, &starts).context("open the journal")?;
            log::info!(
                "journal opened at #{}, {} MB read in {} ms",
                j.next_seq(),
                j.scanned() >> 20,
                started.elapsed().as_millis()
            );
            Some(j)
        };
        // The disk is not served yet, so a snapshot now is exact. One is needed when there
        // is none, and after an agent that stopped without a STOP marker and whose disk was
        // not taken over: the disk file may then lack writes that the journal holds.
        if let Some(j) = &journal {
            let unclean = !args.recover && j.last_kind().is_some_and(|k| k != Kind::Stop);
            if unclean || snapshot::list(&args.journal_dir)?.is_empty() {
                let seq = j.next_seq();
                let s = snapshot::take(
                    &args.backing,
                    &args.journal_dir,
                    seq,
                    j.end(),
                    now_ns,
                    || Ok(seq),
                )?;
                let why = if unclean {
                    ", the last stop was not clean"
                } else {
                    ""
                };
                log::info!("exact snapshot {}{why}", s.path.display());
            }
        }
        let journal_fd = journal.as_ref().map(|j| j.file().as_raw_fd());
        let journal_file = journal.as_ref().map(|j| j.file().try_clone()).transpose()?;
        let shared = Arc::new(Mutex::new(Shared {
            journal,
            in_flight: BTreeMap::new(),
            unwritten: BTreeSet::new(),
            durable: None,
        }));

        if !args.no_journal {
            // Every second, the last durable FLUSH marker is written down for the next
            // opening of the journal to start from.
            let shared = shared.clone();
            std::thread::spawn(move || {
                let mut written = None;
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    let durable = shared.lock().unwrap().durable;
                    if let Some((offset, seq)) = durable.filter(|_| durable != written) {
                        match journal::write_position(&journal_path, offset, seq) {
                            Ok(()) => written = durable,
                            Err(e) => log::error!("write the journal position: {e}"),
                        }
                    }
                }
            });
        }

        if !args.no_journal && !args.snapshot_every.is_zero() {
            let (shared, backing_path, dir, every) = (
                shared.clone(),
                args.backing.clone(),
                args.journal_dir.clone(),
                args.snapshot_every,
            );
            let last_snap = snapshot::list(&dir)?.pop();
            let mut last = last_snap.as_ref().map(|s| s.upto);
            // The next snapshot is due `every` after the last one, even one taken by an
            // agent before this one.
            let every_ns = every.as_nanos() as u64;
            let mut due = last_snap.map_or(now_ns(), |s| s.finished_ns) + every_ns;
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_nanos(due.saturating_sub(now_ns())));
                due = now_ns() + every_ns;
                let ((seq, offset), next) = {
                    let s = shared.lock().unwrap();
                    (s.first_unsettled(), s.next_seq())
                };
                // Nothing reached the journal since the last snapshot: it still serves.
                if last == Some(next) {
                    continue;
                }
                let upto = || {
                    if let Some(f) = &journal_file {
                        f.sync_data()?;
                    }
                    Ok(shared.lock().unwrap().next_seq())
                };
                match snapshot::take(&backing_path, &dir, seq, offset, now_ns, upto) {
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
            // When the agent dies the kernel keeps the disk and holds its I/O, then gives
            // the requests left unfinished to the agent that takes over.
            .ctrl_flags(
                (libublk::sys::UBLK_F_USER_RECOVERY | libublk::sys::UBLK_F_USER_RECOVERY_REISSUE)
                    as u64,
            )
            .dev_flags(if args.recover {
                UblkFlags::UBLK_DEV_F_RECOVER_DEV
            } else {
                UblkFlags::UBLK_DEV_F_ADD_DEV
            })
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
        let ctx = Ctx {
            shared: shared.clone(),
            written: Arc::new(Event::new()),
            journaled: !args.no_journal,
        };
        ctrl.run_target(
            init,
            move |qid, dev: &_| queue(qid, dev, ctx.clone()),
            |c: &UblkCtrl| c.dump(),
        )?;
        // The disk is stopped and every request completed: the disk file holds every
        // write of the journal, and a STOP marker says so once both are durable.
        backing.sync_data()?;
        if let Some(j) = shared.lock().unwrap().journal.as_mut() {
            let seq = j.take_seq();
            let h = Header {
                kind: Kind::Stop,
                seq,
                time_ns: now_ns(),
                offset: 0,
                len: 0,
            };
            j.append(&h, &[])?;
            j.sync()?;
        }
        // A disk taken over is not removed with its control, as one added is.
        if args.recover {
            ctrl.del_dev()?;
        }
        log::info!("stopped cleanly");
        Ok(())
    }

    /// What the tasks of the queues share.
    #[derive(Clone)]
    struct Ctx {
        shared: Arc<Mutex<Shared>>,
        /// Notified each time a record reaches the journal.
        written: Arc<Event>,
        journaled: bool,
    }

    impl Ctx {
        /// Waits until every record before `seq` is in the journal.
        async fn written_before(&self, seq: u64) {
            let done = || {
                self.shared
                    .lock()
                    .unwrap()
                    .unwritten
                    .first()
                    .is_none_or(|&s| s >= seq)
            };
            while !done() {
                let listener = self.written.listen();
                if done() {
                    break;
                }
                listener.await;
            }
        }

        /// Writes a record at its reserved place, then lets the records after it go.
        async fn write_record(&self, h: &Header, at: u64, data: &[u8]) -> i32 {
            let head = journal::head(h, data);
            let iov = [
                libc::iovec {
                    iov_base: head.as_ptr() as *mut _,
                    iov_len: head.len(),
                },
                libc::iovec {
                    iov_base: data.as_ptr() as *mut _,
                    iov_len: data.len(),
                },
            ];
            let sqe = opcode::Writev::new(types::Fixed(2), iov.as_ptr(), 2)
                .offset(at)
                .build()
                .flags(squeue::Flags::FIXED_FILE);
            let r = match submit(sqe).await {
                n if n as usize == head.len() + data.len() => 0,
                n if n < 0 => n,
                _ => -libc::EIO,
            };
            self.shared.lock().unwrap().unwritten.remove(&h.seq);
            self.written.notify(usize::MAX);
            r
        }

        /// Takes a sequence number and reserves the place of a record of `len` bytes.
        fn take(&self, kind: Kind, offset: u64, len: u32) -> (Header, u64) {
            let mut s = self.shared.lock().unwrap();
            let j = s.journal.as_mut().unwrap();
            let h = Header {
                kind,
                seq: j.take_seq(),
                time_ns: now_ns(),
                offset,
                len,
            };
            let at = j.reserve(if kind == Kind::Write { len as usize } else { 0 });
            s.in_flight.insert(h.seq, at);
            s.unwritten.insert(h.seq);
            (h, at)
        }
    }

    fn queue(qid: u16, dev: &UblkDev, ctx: Ctx) {
        let q = Rc::new(UblkQueue::new(qid, dev).unwrap());
        let exe = Rc::new(smol::LocalExecutor::new());
        let mut tasks = Vec::new();
        for tag in q.tags() {
            let (q, ctx) = (q.clone(), ctx.clone());
            tasks.push(exe.spawn(async move {
                match io_task(&q, tag, &ctx).await {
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

    async fn io_task(q: &UblkQueue<'_>, tag: u16, ctx: &Ctx) -> Result<(), UblkError> {
        let mut buf = IoBuf::<u8>::new(q.dev.dev_info.max_io_buf_bytes as usize);
        q.submit_io_prep_cmd(tag, BufDesc::Slice(buf.as_slice()), 0, Some(&buf))
            .await?;
        loop {
            let res = handle(q, tag, buf.as_mut_slice(), ctx).await;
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

    async fn handle(q: &UblkQueue<'_>, tag: u16, buf: &mut [u8], ctx: &Ctx) -> i32 {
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
                let data = &buf[..bytes as usize];
                let disk = opcode::Write::new(types::Fixed(1), data.as_ptr(), bytes)
                    .offset(off)
                    .build()
                    .flags(squeue::Flags::FIXED_FILE);
                let mut res = if ctx.journaled {
                    let (h, at) = ctx.take(Kind::Write, off, bytes);
                    let (journal, disk) =
                        smol::future::zip(ctx.write_record(&h, at, data), submit(disk)).await;
                    ctx.written_before(h.seq).await;
                    ctx.shared.lock().unwrap().in_flight.remove(&h.seq);
                    if journal < 0 {
                        journal
                    } else {
                        disk
                    }
                } else {
                    submit(disk).await
                };
                if res >= 0 && fua {
                    let r = flush(ctx).await;
                    if r < 0 {
                        res = r;
                    }
                }
                res
            }
            libublk::sys::UBLK_IO_OP_FLUSH => flush(ctx).await,
            _ => -libc::EINVAL,
        }
    }

    /// Records the point with a FLUSH marker, then, once every record before it is in
    /// the journal, makes the disk file and the journal durable at once. One sync of the
    /// journal is enough: it is read in order and checked record by record, so a marker
    /// that a crash kept while losing a record before it is never reached.
    async fn flush(ctx: &Ctx) -> i32 {
        if !ctx.journaled {
            return submit(datasync(1)).await;
        }
        let (h, at) = ctx.take(Kind::Flush, 0, 0);
        let r = ctx.write_record(&h, at, &[]).await;
        ctx.written_before(h.seq).await;
        ctx.shared.lock().unwrap().in_flight.remove(&h.seq);
        if r < 0 {
            return r;
        }
        let (disk, journal) = smol::future::zip(submit(datasync(1)), submit(datasync(2))).await;
        if disk < 0 {
            return disk;
        }
        if journal >= 0 {
            let mut s = ctx.shared.lock().unwrap();
            if !s.durable.is_some_and(|(_, seq)| seq >= h.seq) {
                s.durable = Some((at, h.seq));
            }
        }
        journal
    }
}
