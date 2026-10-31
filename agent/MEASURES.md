# Block journal: measures

What the agent costs a disk, and what the journal weighs. Measured on 2026-10-31 with the agent
at commit `10c0dbc`.

## Setup

- Apple M1 MacBook Air, 16 GiB. A Lima VM (vz): 4 vCPU, 4 GiB, Ubuntu 24.04, kernel 6.8.0-117,
  PostgreSQL 16.15, fio 3.36. The VM's disk is a file on the Mac's APFS SSD.
- Three disks, in turn:
  - **native**: the VM's own disk;
  - **plain**: a ublk disk served by the agent with `--no-journal`, over a file on that same disk;
  - **journal**: the same disk, served with the journal. The journal sits on the same disk as the
    data.
- Snapshots are off during the measures (`--snapshot-every 0`).
- On each disk, `fio` runs on the raw disk with `O_DIRECT`, at most 1 GiB or 20 s per job:
  - a database commit: a 4 KiB random write, then `fdatasync`, one at a time;
  - 4 KiB random writes, 32 in flight;
  - 1 MiB sequential writes, 8 in flight.
- Then PostgreSQL runs on ext4 on that disk: `pgbench` at scale 10 (the data fits in memory),
  4 clients, 60 s, latencies from its per-transaction log.
- 3 rounds, with the order of the three disks changed each round. Below are the medians, with
  min-max in parentheses.

To run it again, in the VM: `agent/scripts/bench.sh 60 3`.

## Results

| | native | plain | journal |
|---|---:|---:|---:|
| Commits per second (4 KiB + `fdatasync`) | 2,512 (2,289–2,524) | 1,620 (1,538–1,650) | 663 (663–674) |
| `fdatasync` p50 | 0.36 ms | 0.56 ms | 1.38 ms |
| `fdatasync` p99 | 0.52 ms (0.48–1.94) | 1.81 ms (1.09–1.91) | 3.20 ms (3.16–3.23) |
| 4 KiB random writes per second | 17,236 | 80,314 | 31,965 |
| Sequential writes | 2,450 MiB/s | 633 MiB/s | 294 MiB/s |
| **pgbench, transactions per second** | **5,087** (4,594–5,108) | **3,633** (3,335–3,747) | **1,315** (1,312–1,356) |
| pgbench latency p50 | 0.8 ms | 1.0 ms | 2.5 ms |
| pgbench latency p99 | 2.1 ms (1.4–2.5) | 2.3 ms (2.1–3.2) | 7.9 ms (7.7–8.2) |
| Agent CPU | | 0.31 core | 0.23 core |

Without its journal, the ublk disk costs PostgreSQL 29% of its throughput. The journal, in its
current form, takes another 64%: 1,315 transactions per second instead of 3,633, and a p99 latency
of 7.9 ms instead of 2.3 ms.

The plain disk does more random writes than the native one because the agent writes to its file
through the page cache, which makes them durable only at the next flush. The native disk writes
each one to the device. Those two rows show what the journal adds, not what ublk costs.

## Journal size

| | |
|---|---:|
| Journal per pgbench transaction | 9.2 KiB |
| Journal at full load (1,315 tps) | 12.0 MiB/s, i.e. **42 GiB per hour** |
| Journal bytes per byte written to the disk | 1.006 |

The journal is the disk's writes plus 0.6% (record headers and FLUSH markers). Its size per hour
follows the write rate: about 0.032 GiB per hour for each transaction per second of this workload,
so 3.2 GiB per hour at 100 tps.

The runs start right after a checkpoint, when PostgreSQL logs whole pages on their first change.
Over hours, the size per transaction should be lower.

## Restores

From the crash tests on the same machine (`agent/scripts/witness-test.sh`):

| | |
|---|---:|
| Agent killed with `-9` under load: disk taken over by a new agent | 0.1–0.2 s |
| Journal read at a takeover (from its last durable FLUSH) | 0–2 MiB, 1–2 ms |
| Instant asked → consistent point used, 510 instants | p50 0.7 ms, p99 1.7 s |
| Rebuild brought forward + PostgreSQL started + checks, per instant | 3.0 s |
| Snapshot of a 2 GiB disk under load, full copy (before copies became sparse) | 2.7–3.4 s |

The p99 of 1.7 s comes from instants that fell while the disk waited for its new agent: nothing is
written then. Those runs predate the bounded takeover, which brought the wait from up to 3.2 s down
to 0.2 s. A later run of 30 instants has a p99 of 3.3 ms.

## Where the cost comes from

1. **A FLUSH waits for three syncs in a row.** It syncs the disk file, then the journal, appends
   the FLUSH marker, then syncs the journal again. The plain disk syncs once. Hence 1.38 ms instead
   of 0.56 ms per `fdatasync`. PostgreSQL waits for one on each commit, so its throughput follows.
   - The two files can be synced at once.
   - A single journal sync after the marker is enough: the journal is read in order and checked
     record by record, so a marker that follows a damaged record is never reached.
   - Further on: a journal that alone makes writes durable, with the disk file synced later and
     the end of the journal written to it again after a crash.
2. **Each journal write blocks the disk's only queue.** The record goes into the page cache by a
   plain `pwrite`, under a lock, inside the queue's thread. Every request waits for the copy, and
   for longer if the kernel holds writers back to let writeback catch up. Random writes fall from
   80,314 to 31,965 per second, and sequential writes from 633 to 294 MiB/s.
   - Write the records through io_uring, at offsets reserved under the lock, and have a FLUSH
     wait for every record before its marker.
   - Use more than one queue.
3. **Every byte is written twice to the same disk.** The design puts the journal on a separate
   local NVMe disk. Here both share the VM's disk.

## Limits of these numbers

- A laptop VM, not a server. The host may not carry every flush down to the SSD: 0.36 ms for a
  native `fdatasync` is fast. The absolute latencies are optimistic. The comparisons between the
  three disks are what these measures are for.
- Scale 10 fits in memory: the disk sees PostgreSQL's WAL and checkpoints, not reads.
- 60 s runs, three rounds.

## Raw results

```
round config  commits/s write_p50_us write_p99_us sync_p50_us sync_p99_us rand_w/s seq_MiB/s tps     p50_ms p99_ms transactions journal_bytes device_bytes agent_cpu_s
1     native  2289      57           1614         362         1942        14635    2449.8    5087.08 0.75   1.42   305229       0             0            0
1     plain   1620      79           106          561         1810        84372    644.8     3632.70 1.02   2.30   217953       0             1993302016   18.31
1     journal 663       96           130          1417        3162        31965    235.1     1312.43 2.53   7.86   78749        717894576     713793536    13.39
2     plain   1650      79           142          561         1090        72960    379.5     3334.58 1.07   3.19   200078       0             1751330816   15.94
2     journal 663       96           169          1384        3228        29448    293.7     1315.44 2.50   8.18   78932        752889160     748769280    13.64
2     native  2524      55           73           354         481         17236    1939.4    5107.97 0.70   2.13   306476       0             0            0
3     journal 674       94           132          1352        3195        33158    301.6     1356.30 2.44   7.68   81383        767837440     763596800    13.71
3     native  2512      56           76           362         522         21127    2767.6    4593.73 0.75   2.53   275623       0             0            0
3     plain   1538      80           131          586         1909        80314    632.5     3746.66 0.98   2.14   224788       0             2052255744   18.35
```
