# Block journal: measures

What the agent costs a disk, and what the journal weighs. Measured on 2026-10-31, twice:

- first with the agent at commit `10c0dbc`;
- then after two changes to the journal: a FLUSH syncs both files at once, and the journal records
  go through io_uring.

The figures below are from the second run. The first run is kept under "Before and after".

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

To run it again, in the VM: `agent/scripts/bench.sh 60 3`. To measure only some of the disks:
`CONFIGS=journal agent/scripts/bench.sh 60 2`.

## Results

| | native | plain | journal |
|---|---:|---:|---:|
| Commits per second (4 KiB + `fdatasync`) | 2,573 (2,531–2,635) | 1,757 (1,725–1,758) | 987 (943–1,007) |
| `fdatasync` p50 | 0.35 ms | 0.55 ms | 0.99 ms |
| `fdatasync` p99 | 0.47 ms | 0.68 ms | 1.32 ms (1.19–2.61) |
| 4 KiB random writes per second | 23,944 | 100,246 | 40,668 (33,132–48,429) |
| Sequential writes | 3,737 MiB/s | 991 MiB/s | 286 MiB/s |
| **pgbench, transactions per second** | **5,474** (5,434–5,489) | **3,708** (3,703–3,749) | **1,992** (1,983–1,995) |
| pgbench latency p50 | 0.7 ms | 1.0 ms | 1.7 ms |
| pgbench latency p99 | 1.3 ms | 2.1 ms | 5.0 ms |
| Agent CPU | | 0.31 core | 0.29 core |

Without its journal, the ublk disk costs PostgreSQL 32% of its throughput. The journal takes
another 46%: 1,992 transactions per second instead of 3,708, and a p99 latency of 5.0 ms instead
of 2.1 ms.

The plain disk does more random writes than the native one because the agent writes to its file
through the page cache, which makes them durable only at the next flush. The native disk writes
each one to the device. Those two rows show what the journal adds, not what ublk costs.

## Before and after

The journal disk, through the two changes. The middle column comes from 2 rounds of the journal disk
alone. The native and plain disks also moved between the two full runs (5,087 → 5,474 and
3,633 → 3,708 tps), so the last row compares the journal with the plain disk of the same run.

| Journal disk | First run (`10c0dbc`) | FLUSH syncs at once | Records through io_uring |
|---|---:|---:|---:|
| pgbench, transactions per second | 1,315 | 1,920 | 1,992 |
| pgbench latency p50 | 2.5 ms | 1.7 ms | 1.7 ms |
| pgbench latency p99 | 7.9 ms | 6.4 ms | 5.0 ms |
| `fdatasync` p50 | 1.38 ms | 0.98 ms | 0.99 ms |
| Commits per second (fio) | 663 | 967 | 987 |
| 4 KiB random writes per second | 31,965 | 31,147 | 40,668 |
| Sequential writes | 294 MiB/s | 279 MiB/s | 286 MiB/s |
| Throughput kept, against the plain disk | 36% | | 54% |

1. **A FLUSH syncs the disk file and the journal at once, and the journal only once.** It used to
   sync the disk file, then the journal, then append the FLUSH marker and sync the journal again:
   three syncs in a row. The journal is read in order and checked record by record, so a marker
   that a crash kept while losing a record before it is never reached: one sync after the marker
   is enough. +46% transactions per second.
2. **The journal records go through io_uring, at places reserved at the end of the journal.** A
   write is acknowledged only once its record and every record before it are in the journal.
   Whatever a crash leaves out of the journal was then never acknowledged, and the kernel gives it
   again to the agent that takes over. Before, the queue's thread wrote each record itself with a
   plain `pwrite`. The gain is smaller than hoped: on ext4, io_uring copies a buffered write into
   the page cache right away, in the thread that submits it, so the copy still runs in the queue's
   thread.

### Since: the journal in segments

The journal was then cut into segments of 4 MiB. The FLUSH now syncs the open segment, and any full
segment not closed yet. Three builds of the agent were measured on the journal disk, alternated in one
session, one round each, twice:

- before segments;
- with segments, syncing one file after the other;
- with segments, syncing all files at once.

| Journal disk | Before segments | Segments, syncs in turn | Segments, syncs at once |
|---|---:|---:|---:|
| pgbench, transactions per second | 1,882 / 1,949 | 1,952 / 1,737 | 1,925 / 1,478 |
| pgbench latency p99 | 6.2 / 5.5 ms | 5.2 / 7.7 ms | 5.4 / 11.0 ms |
| 4 KiB random writes per second | 30,432 / 33,716 | 55,142 / 56,729 | 57,262 / 54,773 |

The machine slowed down during the second round, in the order the builds ran. The first round shows
no cost from segments, and the measures cannot tell the two ways of syncing apart: the agent syncs
all the files at once, which can only shorten a FLUSH. Random writes go up by about 70%.

## Journal size

| | |
|---|---:|
| Journal per pgbench transaction | 8.5 KiB |
| Journal at full load (1,992 tps) | 16.6 MiB/s, i.e. **58 GiB per hour** |
| Journal bytes per byte written to the disk | 1.006 |

The journal is the disk's writes plus 0.6% (record headers and FLUSH markers). Its size per hour
follows the write rate: about 0.029 GiB per hour for each transaction per second of this workload,
so 2.9 GiB per hour at 100 tps.

The runs start right after a checkpoint, when PostgreSQL logs whole pages on their first change.
Over hours, the size per transaction should be lower.

## Restores

From the crash tests on the same machine (`agent/scripts/witness-test.sh`):

| | |
|---|---:|
| Agent killed with `-9` under load: disk taken over by a new agent | 0.1–0.2 s |
| Journal read at a takeover (from its last durable FLUSH) | 0–12 MiB, 0–6 ms |
| Instant asked → consistent point used, 510 instants | p50 0.7 ms, p99 1.7 s |
| Rebuild brought forward + PostgreSQL started + checks, per instant | 2.4–3.0 s |
| Snapshot of a 2 GiB disk under load, full copy (before copies became sparse) | 2.7–3.4 s |

The p99 of 1.7 s comes from instants that fell while the disk waited for its new agent: nothing is
written then. That run predates the bounded takeover, which brought the wait from up to 3.2 s down
to 0.2 s. With the journal written through io_uring, a run with 3 kills and 26 instants has a p99
of 0.9 ms.

## What is left of the cost

1. **Every byte is written twice to the same disk.** The design puts the journal on a separate
   local NVMe disk. Here both share the VM's disk.
2. **A FLUSH still syncs two files on one device**: 0.99 ms against 0.55 ms for the plain disk. The
   journal alone could make writes durable. A FLUSH would then sync only the journal, the disk file
   would be synced later, and after a crash the end of the journal would be written to it again.
3. **The queue's thread still copies each record.** The copy could move to other threads, or
   records could be written with `O_DIRECT`, padded to the block size. More than one queue would
   spread the work too.

## Limits of these numbers

- A laptop VM, not a server. The host may not carry every flush down to the SSD: 0.35 ms for a
  native `fdatasync` is fast. The absolute latencies are optimistic. The comparisons between the
  three disks are what these measures are for.
- Scale 10 fits in memory: the disk sees PostgreSQL's WAL and checkpoints, not reads.
- 60 s runs, three rounds.

## Raw results

Second run, after the two changes:

```
round config  commits/s write_p50_us write_p99_us sync_p50_us sync_p99_us rand_w/s seq_MiB/s tps     p50_ms p99_ms transactions journal_bytes device_bytes agent_cpu_s
1     native  2573      54           76           350         465         23944    3737.2    5434.44 0.70   1.29   326068       0             0            0
1     plain   1757      79           104          553         676         98402    991.3     3748.47 0.99   2.13   224902       0             2078875648   18.56
1     journal 943       83           122          995         2605        33132    286.0     1982.49 1.69   5.02   118945       1043982976    1037582336   17.20
2     plain   1725      79           106          561         700         100246   851.9     3703.35 1.01   2.14   222195       0             2034593792   18.49
2     journal 987       82           120          987         1319        48429    263.1     1992.43 1.69   5.01   119546       1044383280    1038049280   17.19
2     native  2635      54           72           346         444         22791    4249.0    5488.52 0.69   1.25   329316       0             0            0
3     journal 1007      82           120          971         1188        40668    310.1     1995.03 1.69   4.90   119705       1021601680    1015255040   17.19
3     native  2531      57           74           358         506         24212    3723.6    5474.27 0.69   1.29   328439       0             0            0
3     plain   1758      78           103          553         659         101253   1087.0    3707.77 1.00   2.15   222465       0             2011901952   18.45
```

Journal disk only, after the FLUSH change:

```
round config  commits/s write_p50_us write_p99_us sync_p50_us sync_p99_us rand_w/s seq_MiB/s tps     p50_ms p99_ms transactions journal_bytes device_bytes agent_cpu_s
1     journal 934       96           144          987         2638        30764    299.4     1801.37 1.71   7.97   108085       969599472     963334144    15.74
2     journal 1000      94           157          971         1319        31530    258.1     2039.36 1.64   4.90   122367       1040050144    1033560064   16.30
```

First run, at `10c0dbc`:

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
