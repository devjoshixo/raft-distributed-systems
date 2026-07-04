# Distributed Systems — MIT 6.5840

Building the classic distributed-systems primitives by hand, one rung at a time:
**MapReduce → Key/Value store → Raft → a flagship system on my own Raft.**

This is a self-directed run through MIT's [6.5840](https://pdos.csail.mit.edu/6.824/)
(Distributed Systems) labs. The goal isn't to finish fast — it's to be able to *prove
each piece correct*, not just watch it pass. The headline skill I'm practicing here is
verification: prove it wrong from a seed, don't settle for "it works."

Every design decision gets written out in plain English before any code, and every
session ends with the build green. Progress is logged one dated line at a time — the
streak is the metric.

---

## Status

| Component | State | Notes |
|---|---|---|
| Lab 1 — MapReduce coordinator | **Done** | task assignment, map/reduce phase tracking, crash detection |
| Lab 1 — MapReduce worker (map phase) | **Done** | read → map → partition → crash-safe write → report |
| Lab 1 — MapReduce worker (reduce phase) | **Done** | read a column → sort → group by key → reduce → crash-safe `mr-out-Y` |
| Lab 2 — Key/Value store | **In progress** | client/clerk + server, at-most-once semantics |
| Lab 3 — Raft (2A–2C) | Planned | leader election → log replication → persistence |
| Flagship — a system on my own Raft | Planned | after the labs |

**Right now:** Lab 1 is complete — the full MapReduce pipeline (map, shuffle, reduce,
crash recovery) passes all 7 tests under `-race -count=5`. Lab 2 (Key/Value store) is
underway.

---

## Lab 1: MapReduce

A coordinator hands out work; a pool of workers pull tasks, execute them, and report
back. There is no central index and no chatter between workers — they coordinate purely
through a filename convention (more on that below). Workers can crash at any time and
the job still completes.

### The pipeline

```
   inputs            MAP workers           intermediate           REDUCE workers        outputs
  pg-*.txt      ┌──────────────────┐      mr-X-Y files       ┌────────────────────┐
 ───────────▶   │ read file        │ ───▶ mr-0-0 .. mr-0-N   │ read column Y       │ ───▶  mr-out-0
  file 0        │ mapf()           │      mr-1-0 .. mr-1-N    │ (all mr-*-Y)        │       mr-out-1
  file 1        │ bucket =         │      mr-2-0 .. mr-2-N    │ sort + group by key │         ...
    ...         │  ihash(key)%N    │        ...               │ reducef()           │       mr-out-(N-1)
  file M-1      │ write mr-X-Y     │                          │ write mr-out-Y      │
               └──────────────────┘                          └────────────────────┘
              M = nMap = number of input files            N = nReduce (10, set by the driver)
```

One map task per input file. Each map task partitions its output into `nReduce`
buckets. Each reduce task owns one bucket across every map task.

### Intermediate files: `mr-X-Y`

The filename *is* the coordinate — `X` = which map task wrote it, `Y` = which reduce
bucket it belongs to. This is the whole coordination mechanism: **convention over
coordination.** Map writes files by a naming formula; reduce reconstructs the exact
list of files it needs from that same formula. Nobody keeps a registry.

```
                    reduce bucket Y  (a REDUCE task reads one COLUMN ↓)
                 Y=0        Y=1        Y=2      ...    Y=N-1
             ┌──────────┬──────────┬──────────┬─────┬────────────┐
   map X=0   │  mr-0-0  │  mr-0-1  │  mr-0-2  │ ... │ mr-0-(N-1) │  ← a MAP task writes one ROW →
   map X=1   │  mr-1-0  │  mr-1-1  │  mr-1-2  │ ... │ mr-1-(N-1) │
   map X=2   │  mr-2-0  │  mr-2-1  │  mr-2-2  │ ... │ mr-2-(N-1) │
     ...     │   ...    │   ...    │   ...    │ ... │    ...     │
   map X=M-1 │ mr-(M-1)-0 ...      │          │ ... │mr-(M-1)-(N-1)│
             └──────────┴──────────┴──────────┴─────┴────────────┘
              reduce 0   reduce 1   reduce 2        reduce N-1
```

- A **map task writes an entire row** — one file per reduce bucket.
- A **reduce task reads an entire column** — the same bucket `Y` from every map task.

### Partitioning: `ihash(key) % nReduce`

Which bucket a key lands in is decided by hashing the key and wrapping it into the
`nReduce` slots with a modulo:

```go
bucket := ihash(key) % nReduce
```

Two properties do all the work:

- **Deterministic** — the same key always produces the same bucket, on every machine,
  with zero coordination. That is how independent map tasks agree on where `"the"` goes.
- **Even spread** — hashing scatters keys uniformly across buckets, so reduce workers
  get balanced piles (picking, say, the first letter instead would starve most buckets).

The guarantee that matters: a single bucket holds **many** keys, but every occurrence
of **one** key lands in exactly **one** bucket — never split. That is what lets a single
reduce worker own a key completely and count it correctly.

### Crash safety

Map output is written to a temp file and then `os.Rename`d into its final `mr-X-Y` name.
On POSIX a rename within a directory is atomic, so a reader never sees a half-written
file — it either does not exist yet or exists complete. A worker that dies mid-write
just leaves a harmless orphan temp file. Intermediate pairs are JSON-encoded so the
reduce side can decode them back one record at a time.

On the coordinator side, every `GetTask` call sweeps for tasks that have been
in-progress past a 10-second timeout and re-queues them, so work assigned to a dead or
hung worker gets picked up by someone else. Combined with atomic renames, re-executing a
task is safe.

---

## Design decisions and what I learned

- **Convention over coordination.** The `mr-X-Y` name is a from-to coordinate, not a
  pointer into some index. No central registry of intermediate files — both sides just
  agree on the formula. This is the idea that made the whole design click.
- **The bucket asymmetry.** One bucket → many keys; one key → all its pairs in exactly
  one bucket, never spread. I first assumed a bucket was per-key; it's per reduce
  partition.
- **`% nReduce` is the quiet hero.** Modulo is the "wrap any number into exactly N
  slots" hammer — the same trick shows up in sharding, consistent hashing, and hash
  maps everywhere.
- **Files over a database for intermediate data.** Bulk, write-once, read-once,
  disposable data belongs on local disk, not in a DB. That's what real systems
  (Google/Hadoop) do, and it's the right call here.
- **Atomic writes via temp + rename** are how you get crash safety without locks or a
  journal.
- **Go along the way:** `switch` has no fall-through; RPC replies are filled
  by-reference, so a helper returns the struct rather than the `ok` bool; the RPC method
  name is a string like `"Coordinator.GetTask"`.
- **Verification over vibes.** The point of each rung is to be able to argue *why* it's
  correct under crashes and concurrency — not just to see a green check. Concrete payoff:
  all tests passed, but digging into the coordinator I found it handing the *same* reduce
  task to multiple workers. It stayed correct anyway — reduce is deterministic and output
  lands via atomic rename, so duplicate work is harmless, not corrupting. Real systems
  don't *prevent* redundant work; they make it *safe*. Fixed the bug regardless, since it
  had also silently broken crash-recovery for reduce tasks.

---

## Layout

The lab code I own lives in `src/mr/`:

| File | Responsibility |
|---|---|
| `src/mr/coordinator.go` | Task assignment, map/reduce phase tracking, crash detection and reassignment, done-check |
| `src/mr/worker.go` | Worker loop, `doMap` (read → map → partition → crash-safe write → report), `doReduce` (read column → sort → group → reduce → crash-safe write → report), RPC helpers |
| `src/mr/rpc.go` | Shared RPC types and the task-type constants (Map / Reduce / Wait / Done) |

Everything else under `src/` is MIT-provided scaffolding (drivers in `src/main/`, the
map/reduce apps in `src/mrapps/`, and future labs).

---

## Running it

All commands run from `6.5840/src`. The coordinator and workers talk over a Unix-domain
socket; the driver hard-codes `nReduce = 10`.

Build everything and run the MapReduce test suite (with the race detector):

```bash
cd 6.5840/src
make mr
```

Run a single test (word count):

```bash
cd 6.5840/src/mr
go test -v -race -run TestWc
```

Available tests: `TestWc`, `TestIndexer`, `TestMapParallel`, `TestReduceParallel`,
`TestJobCount`, `TestEarlyExit`, `TestCrashWorker`.

Run it by hand — build the word-count plugin, start a coordinator, then workers in other
terminals:

```bash
cd 6.5840/src/mrapps && go build -race -buildmode=plugin wc.go

cd ../main
./mrcoordinator /var/tmp/mr-sock pg-*.txt        # coordinator <sockname> <inputs...>
./mrworker ../mrapps/wc.so /var/tmp/mr-sock      # worker <plugin.so> <sockname>
```

> The full suite passes under the race detector, run repeatedly to shake out
> timing-dependent bugs: `cd 6.5840/src && go test -race -count=5 ./mr/`.

---

## Working style

- **Short, focused sessions** (~45 min on weekdays): move one design decision or write
  one narrow piece, then stop. Longer blocks on Sundays for integration.
- **Journal-driven.** One dated line per session recording what got done and the single
  next physical action. The streak is the metric.
- **Design-first.** Pin the design in plain English before opening the editor, hardest
  on the difficult milestones.
- **One rung + its test.** Keep the build green after every unit of work; test
  concurrent code with `-race`.
- **Prove it wrong.** Verification is the skill I'm actually training — try to break it
  from a seed before believing it.

---

## Roadmap

- [x] **Lab 1 — MapReduce** — coordinator, map, and reduce done; all 7 tests green under `-race`.
- [~] **Lab 2 — Key/Value store** — in progress
- [ ] **Lab 3 — Raft (2A–2C)** — leader election → log replication → persistence
- [ ] **Flagship** — a distributed system built on my own Raft
