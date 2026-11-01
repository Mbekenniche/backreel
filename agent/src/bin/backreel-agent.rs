//! backreel-agent serves a ublk disk over a backing file and journals every write to it.
//!
//! The disk is stored in a file or a block device. A write goes to the journal and to
//! the disk at once, through io_uring, its record at a place reserved at the end of the
//! journal's open segment. It is acknowledged once its
//! record and every record before it are in the journal: whatever a crash leaves out of
//! the journal was never acknowledged, and the kernel gives it again to the agent that
//! takes over. The disk declares a volatile write cache and FUA, so the kernel sends
//! FLUSH: the agent then appends a FLUSH marker, makes the disk and the journal durable,
//! and only then acknowledges. A FUA write is acknowledged the same way.
//!
//! The disk outlives the agent: when the agent dies, the kernel holds the I/O of the
//! disk, and an agent started with --recover takes the disk over and gets the requests
//! the dead one left unfinished again. A clean stop ends the journal with a STOP marker.
//!
//! When the disk went away without a clean stop, as when its node crashed, the journal
//! and the disk may each hold writes the other lacks. Before a write goes to the disk,
//! its regions are marked in dirty.map; the next agent writes what the marked regions
//! hold to the journal again before it serves the disk.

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
    use std::ffi::CString;
    use std::fs::{File, OpenOptions};
    use std::io::{self, Seek, SeekFrom, Write};
    use std::os::unix::io::AsRawFd;
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use anyhow::{Context, Result};
    use backreel_agent::dirty::{self, Dirty};
    use backreel_agent::journal::{self, now_ns, Full, Header, Kind, Place, Writer};
    use backreel_agent::snapshot;
    use clap::Parser;
    use event_listener::Event;
    use io_uring::{opcode, squeue, types};
    use libublk::helpers::IoBuf;
    use libublk::io::{UblkDev, UblkQueue};
    use libublk::uring_async::ublk_submit_sqe_async;
    use libublk::{ctrl::UblkCtrl, BufDesc, UblkError, UblkFlags};

    /// Serve a ublk disk over a backing file or block device, and journal every write to it.
    #[derive(Parser)]
    struct Args {
        /// File or block device the disk is stored in.
        #[arg(long)]
        backing: PathBuf,
        /// Directory of the journal and the snapshots.
        #[arg(long)]
        journal_dir: PathBuf,
        /// Size at which a segment of the journal is closed, in MiB.
        #[arg(long, default_value_t = 4)]
        segment_mib: u64,
        /// Age at which a segment of the journal holding records is closed.
        #[arg(long, default_value = "1s", value_parser = humantime::parse_duration)]
        segment_every: Duration,
        /// ublk device id; -1 picks a free one.
        #[arg(long, default_value_t = -1)]
        id: i32,
        /// Take over the disk --id from an agent that died, without the disk going away.
        #[arg(long)]
        recover: bool,
        /// Interval between two snapshots taken while the disk runs; 0 takes none.
        #[arg(long, default_value = "1h", value_parser = humantime::parse_duration)]
        snapshot_every: Duration,
        /// Take no snapshot of the disk at all, not even the exact one at start: when the
        /// journal leaves the directory as it is shipped, and replays start from keyframes
        /// taken apart from it.
        #[arg(long, conflicts_with = "snapshot_every")]
        no_snapshots: bool,
        /// Serve the disk without journaling, to measure what the journal costs.
        #[arg(long)]
        no_journal: bool,
        /// Queue depth: requests in flight at once.
        #[arg(long, default_value_t = 64)]
        depth: u16,
        /// File written with the id of the ublk device once the disk is served.
        #[arg(long)]
        ready_file: Option<PathBuf>,
        /// Unix socket that tells, to each connection, how far the disk is durable:
        /// {"durable":D,"next":N}, every write before D on the backing device, and N the
        /// sequence number the next record takes.
        #[arg(long)]
        control_socket: Option<PathBuf>,
    }

    /// What the queue thread, the segment thread and the snapshot thread share.
    struct Shared {
        journal: Option<Writer>,
        /// The records taken but not yet settled. A write settles once acknowledged, a
        /// FLUSH marker once in the journal.
        in_flight: BTreeSet<u64>,
        /// The records whose place is reserved but that are not in the journal yet.
        unwritten: BTreeSet<u64>,
        /// The segments that take no more records, until they are closed.
        full: Vec<Full>,
        /// Every write before it is durable on the backing device; 0 while unknown.
        durable: u64,
        /// The regions of the disk that may differ from what the journal says.
        dirty: Option<Dirty>,
    }

    /// How long a region stays marked after its last write, once synced: the regions in
    /// use are not marked again, with a sync, at each write.
    const IDLE: Duration = Duration::from_secs(5);

    impl Shared {
        fn next_seq(&self) -> u64 {
            self.journal.as_ref().map_or(0, |j| j.next_seq())
        }

        /// The first write a snapshot started now may miss.
        fn first_unsettled(&self) -> u64 {
            self.in_flight.first().copied().unwrap_or(self.next_seq())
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

    /// Writes the id of the disk to `path`, whole or not at all: whoever waits for the
    /// disk reads it there once it is served.
    fn write_ready(path: &Path, id: u32) -> io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{id}\n"))?;
        std::fs::rename(&tmp, path)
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
        // Opened first: an agent that has no disk to serve fails before it touches the
        // one it was told to take over, which may be another's.
        let mut backing = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&args.backing)
            .with_context(|| format!("open {}", args.backing.display()))?;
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
        // The size of a block device is not its length in the metadata.
        let size = backing.seek(SeekFrom::End(0))?;

        let mut journal = if args.no_journal {
            None
        } else {
            let started = Instant::now();
            // Only the segments not closed are read: a takeover stays short however long
            // the journal grows.
            let j = Writer::open(&args.journal_dir, args.segment_mib << 20)
                .context("open the journal")?;
            log::info!(
                "journal opened at #{}, {} KiB read in {} ms",
                j.next_seq(),
                j.scanned() >> 10,
                started.elapsed().as_millis()
            );
            Some(j)
        };
        let mut dirty = match &journal {
            Some(_) => Some(Dirty::open(&args.journal_dir, size).context("open dirty.map")?),
            None => None,
        };
        // A disk that went away without a clean stop, and that no agent took over: the
        // journal is brought to what the disk holds before anything is served.
        let mut corrected = false;
        if let (Some(j), Some(d)) = (journal.as_mut(), dirty.as_mut()) {
            let unclean = !args.recover
                && match j.last_kind() {
                    Some(Kind::Stop) => false,
                    Some(_) => true,
                    // Every record lost: only marks tell that anything was written.
                    None => !d.marked().is_empty(),
                };
            if unclean {
                let started = Instant::now();
                let (regions, bytes) =
                    dirty::correct(d, &backing, j).context("write the dirty regions")?;
                log::info!(
                    "the last stop was not clean: {regions} dirty regions ({} MiB) of the disk written to the journal again in {} ms",
                    bytes >> 20,
                    started.elapsed().as_millis()
                );
                corrected = true;
            }
        }
        // The disk is not served yet, so a snapshot now is exact.
        if let Some(j) = &journal {
            if !args.no_snapshots && snapshot::list(&args.journal_dir)?.is_empty() {
                let seq = j.next_seq();
                let s = snapshot::take(&args.backing, &args.journal_dir, seq, now_ns, || Ok(seq))?;
                log::info!("exact snapshot {}", s.path.display());
            }
        }
        // After a clean stop the disk was synced, and so it is when nothing was written or
        // the journal was just brought to it. After an agent that died, nothing tells
        // until the first FLUSH.
        let durable = journal.as_ref().map_or(0, |j| match j.last_kind() {
            None | Some(Kind::Stop) => j.next_seq(),
            _ if corrected => j.next_seq(),
            _ => 0,
        });
        let shared = Arc::new(Mutex::new(Shared {
            journal,
            in_flight: BTreeSet::new(),
            unwritten: BTreeSet::new(),
            full: Vec::new(),
            durable,
            dirty,
        }));

        if let Some(path) = &args.control_socket {
            // The socket of an agent that died is still there.
            let _ = std::fs::remove_file(path);
            let listener =
                UnixListener::bind(path).with_context(|| format!("bind {}", path.display()))?;
            let shared = shared.clone();
            std::thread::spawn(move || {
                for mut conn in listener.incoming().flatten() {
                    let (durable, next) = {
                        let s = shared.lock().unwrap();
                        (s.durable, s.next_seq())
                    };
                    let _ = writeln!(conn, r#"{{"durable":{durable},"next":{next}}}"#);
                }
            });
        }

        if !args.no_journal {
            // The open segment is taken out of use once old enough, and a full segment is
            // closed once all its records are written. It stays listed until then, so that
            // a FLUSH makes it durable meanwhile.
            let (shared, every) = (shared.clone(), args.segment_every.as_nanos() as u64);
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_millis(10));
                let ready: Vec<Full> = {
                    let mut guard = shared.lock().unwrap();
                    let s = &mut *guard;
                    let j = s.journal.as_mut().unwrap();
                    if j.opened_ns()
                        .is_some_and(|t| now_ns().saturating_sub(t) >= every)
                    {
                        s.full.extend(j.seal());
                    }
                    let first_unwritten = s.unwritten.first().copied();
                    s.full
                        .iter()
                        .filter(|f| first_unwritten.is_none_or(|u| f.last_seq < u))
                        .cloned()
                        .collect()
                };
                for f in &ready {
                    if let Err(e) = f.close() {
                        log::error!("close {}: {e}", f.path.display());
                    }
                }
                let closed: Vec<_> = ready.into_iter().map(|f| f.path).collect();
                shared
                    .lock()
                    .unwrap()
                    .full
                    .retain(|f| !closed.contains(&f.path));
            });
        }

        if !args.no_journal {
            // The regions synced and left alone are unmarked, now and then.
            let shared = shared.clone();
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_secs(1));
                let mut guard = shared.lock().unwrap();
                let s = &mut *guard;
                if let Some(d) = s.dirty.as_mut() {
                    if let Err(e) = d.clear(s.durable, IDLE.as_nanos() as u64) {
                        log::error!("unmark the regions: {e}");
                    }
                }
            });
        }

        if !args.no_journal && !args.no_snapshots && !args.snapshot_every.is_zero() {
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
                let (seq, next) = {
                    let s = shared.lock().unwrap();
                    (s.first_unsettled(), s.next_seq())
                };
                // Nothing reached the journal since the last snapshot: it still serves.
                if last == Some(next) {
                    continue;
                }
                let upto = || Ok(shared.lock().unwrap().next_seq());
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
            // Fixed file 1: the disk. The segments of the journal change, and go through
            // plain file descriptors.
            let n = tgt.nr_fds as usize;
            tgt.fds[n] = backing_fd;
            tgt.nr_fds += 1;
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
        let ready_file = args.ready_file.clone();
        ctrl.run_target(
            init,
            move |qid, dev: &_| queue(qid, dev, ctx.clone()),
            move |c: &UblkCtrl| {
                c.dump();
                if let Some(path) = &ready_file {
                    if let Err(e) = write_ready(path, c.dev_info().dev_id) {
                        log::error!("write {}: {e}", path.display());
                    }
                }
            },
        )?;
        // The disk is stopped and every request completed: the disk holds every write of
        // the journal, and a STOP marker says so once both are durable. Every segment is
        // closed.
        backing.sync_data()?;
        let mut guard = shared.lock().unwrap();
        let s = &mut *guard;
        if let Some(j) = s.journal.as_mut() {
            let seq = j.take_seq();
            let h = Header {
                kind: Kind::Stop,
                seq,
                time_ns: now_ns(),
                offset: 0,
                len: 0,
            };
            s.full.extend(j.append(&h, &[])?);
            for f in s.full.drain(..) {
                f.close()?;
            }
            j.close()?;
        }
        if let Some(d) = s.dirty.as_mut() {
            d.clear_all()?;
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
        async fn write_record(&self, h: &Header, place: &Place, data: &[u8]) -> i32 {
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
            let sqe = opcode::Writev::new(types::Fd(place.file.as_raw_fd()), iov.as_ptr(), 2)
                .offset(place.at)
                .build();
            let r = match submit(sqe).await {
                n if n as usize == head.len() + data.len() => 0,
                n if n < 0 => n,
                _ => -libc::EIO,
            };
            self.shared.lock().unwrap().unwritten.remove(&h.seq);
            self.written.notify(usize::MAX);
            r
        }

        /// Takes a sequence number and reserves the place of a record of `len` bytes. The
        /// regions of a write are marked first, before it can go to the disk.
        fn take(&self, kind: Kind, offset: u64, len: u32) -> io::Result<(Header, Place)> {
            let mut guard = self.shared.lock().unwrap();
            let s = &mut *guard;
            let j = s.journal.as_mut().unwrap();
            if let (Kind::Write, Some(d)) = (kind, s.dirty.as_mut()) {
                d.write(j.next_seq(), offset, len as u64)?;
            }
            let h = Header {
                kind,
                seq: j.next_seq(),
                time_ns: now_ns(),
                offset,
                len,
            };
            let data_len = if kind == Kind::Write { len as usize } else { 0 };
            let (place, full) = j.reserve(h.seq, data_len)?;
            // Taken only once its place is: a number taken without a record would be a gap.
            j.take_seq();
            s.full.extend(full);
            s.in_flight.insert(h.seq);
            s.unwritten.insert(h.seq);
            Ok((h, place))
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

    /// Makes the files durable, one after the other.
    async fn datasync_files(files: &[Arc<File>]) -> i32 {
        for f in files {
            let sqe = opcode::Fsync::new(types::Fd(f.as_raw_fd()))
                .flags(types::FsyncFlags::DATASYNC)
                .build();
            let r = submit(sqe).await;
            if r < 0 {
                return r;
            }
        }
        0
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
                    let (h, place) = match ctx.take(Kind::Write, off, bytes) {
                        Ok(t) => t,
                        Err(e) => {
                            log::error!("journal: {e}");
                            return -libc::EIO;
                        }
                    };
                    let (journal, disk) =
                        smol::future::zip(ctx.write_record(&h, &place, data), submit(disk)).await;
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
    /// the journal, makes the disk and the journal durable at once. One sync of each
    /// segment is enough: the journal is read in order and checked record by record, so a
    /// marker that a crash kept while losing a record before it is never reached.
    async fn flush(ctx: &Ctx) -> i32 {
        if !ctx.journaled {
            return submit(datasync(1)).await;
        }
        let (h, place) = match ctx.take(Kind::Flush, 0, 0) {
            Ok(t) => t,
            Err(e) => {
                log::error!("journal: {e}");
                return -libc::EIO;
            }
        };
        let r = ctx.write_record(&h, &place, &[]).await;
        ctx.written_before(h.seq).await;
        ctx.shared.lock().unwrap().in_flight.remove(&h.seq);
        if r < 0 {
            return r;
        }
        // The disk, the marker's segment, and the full segments not closed yet, which may
        // hold records before it: all synced at once. Every write settled before the sync
        // of the disk starts is on the disk once it ends.
        let (full, settled): (Vec<_>, u64) = {
            let s = ctx.shared.lock().unwrap();
            (
                s.full.iter().map(|f| f.file.clone()).collect(),
                s.first_unsettled(),
            )
        };
        let segment = std::slice::from_ref(&place.file);
        let ((disk, open), full) = smol::future::zip(
            smol::future::zip(submit(datasync(1)), datasync_files(segment)),
            datasync_files(&full),
        )
        .await;
        if disk >= 0 {
            let mut s = ctx.shared.lock().unwrap();
            s.durable = s.durable.max(settled);
        }
        [disk, open, full].into_iter().find(|&r| r < 0).unwrap_or(0)
    }
}
