# Lab 4 (Raft): who does what

The work is split by file, so each person mostly edits files nobody else touches.

| Person | Area | Files (in `6.5840/src/raft/`) |
|---|---|---|
| **Shakespeare** | Followers and candidates: elections, voting, receiving entries | `election.go`, `append_entries.go` |
| **MR Ghost** | Leader: heartbeats, sending entries, committing | `replication.go` |
| **Lucy** | State: applying entries, persistence, snapshots | `apply.go`, `persist.go`, `snapshot.go` |
| Shared | Raft struct, `Make()`, log helpers, RPC messages | `raft.go`, `log.go`, `rpc.go` |

Tell the others before you change a shared file, and push that change on its own.
Don't edit `config.go`, `test_test.go`, `persister.go`, `labrpc` or `labgob`: grading uses the originals.

Already done: the Figure 2 fields, RPC structs, log index helpers, `GetState()` and
the setup in `Make()`. Everything marked `TODO <name>` is still to be written, so all
the tests that need a leader fail for now.

## Steps

Finish a step together before starting the next: later tests fail in confusing ways
when an earlier part is shaky. A step is done when its check passes.

### 1. Leader election (2A, basic part)

- **Shakespeare**: `resetElectionTimer`, `becomeFollower`, `ticker`, `startElection`,
  `RequestVote`, and the 2A part of `AppendEntries` (term check, timer reset).
- **MR Ghost**: `becomeLeader`, `heartbeatLoop`, and `replicateTo` sending empty heartbeats.
- **Lucy**: doesn't need 2A, so start on `applier` (2B) and `persist`/`readPersist` (2C).
  Test the latter with a small test of your own: save, create a new Raft, compare.

Check: `./test.sh 2A 10` and `./test.sh 2A 1 -race`

### 2. Log replication (2B, basic part)

- **Shakespeare**: the rest of `AppendEntries` (PrevLog check, conflicts, `commitIndex`)
  and the "is the candidate's log up to date" check in `RequestVote` (section 5.4.1).
- **MR Ghost**: `Start`, `replicateTo` with entries, reply handling, `advanceCommitIndex`.
- **Lucy**: finish `applier`, then lead on getting `TestBasicAgree2B` to pass and on the
  time limits (2B should take about a minute at most, and under 5 s of CPU).

Check: `./test.sh 2B 10`, and 2A still passes

### 3. Persistence (2C, advanced part)

- **Lucy**: merge `persist`/`readPersist`, and check that every change to `currentTerm`,
  `votedFor` or `log` is followed by `persist()`.
- **Shakespeare**: fast backup, follower side (fill in `XTerm`, `XIndex`, `XLen`).
- **MR Ghost**: fast backup, leader side (use them to move `nextIndex`).

Check: `./test.sh 2C 10`, and 2A and 2B still pass

### 4. Snapshots (2D, advanced part)

- **Lucy**: `Snapshot`, the `InstallSnapshot` handler, delivering snapshots in `applier`,
  and saving and restoring `baseIndex` and the snapshot.
- **MR Ghost**: `replicateTo` sends `InstallSnapshot` when `nextIndex[server] <= baseIndex`.
- **Shakespeare**: make `AppendEntries` work when `PrevLogIndex < baseIndex`, and check that
  all code uses the `log.go` helpers instead of indexing `rf.log`.

Check: `./test.sh 2D 10`

### 5. Before handing in (everyone)

- `./test.sh . 10` and `./test.sh . 1 -race` pass. Limits: 600 s in total, 120 s per test.
- Each person reviews one other person's files.
- Check whether the hand-in must be a single `raft.go`. If so, paste the other files into it
  (they are all `package raft`) and merge the imports.

## Where the parts meet

| Function | Written by | Used by |
|---|---|---|
| `becomeFollower(term)` | Shakespeare | everyone, on seeing a higher term |
| `resetElectionTimer()` | Shakespeare | Lucy, in `InstallSnapshot` |
| `becomeLeader()` | MR Ghost | Shakespeare, on winning an election |
| `persist()` | Lucy | everyone, after changing persistent state |
| `applyCond` | Lucy waits on it | Shakespeare and MR Ghost signal it when `commitIndex` moves |

You can call these before they are finished; the empty versions compile and do nothing.

## Rules for everyone

1. Hold `rf.mu` whenever you touch Raft state. Functions commented "Caller holds rf.mu" don't
   lock it themselves; locking twice deadlocks.
2. Never hold `rf.mu` during an RPC or while sending on `applyCh`.
3. After an RPC returns, lock again and check that you are still in the same role and that
   `rf.currentTerm == args.Term`. If not, ignore the reply.
4. Only reset the election timer when you grant a vote, start an election, or hear from the
   *current* leader.
5. `go.mod` says Go 1.15, so loop variables are shared between iterations. Pass them in:
   `go func(server int) { ... }(i)`.
6. Loops must check `rf.killed()` and must sleep or wait on a condition.

Timing to start from: heartbeat every 100–120 ms (the limit is 10 per second), and an election
timeout random between about 500 and 1000 ms.

## Fast backup

When the PrevLog check fails, the follower replies with:

- log too short: `XTerm = -1`, `XLen = lastLogIndex()+1`
- wrong term: `XTerm` = term it has at `PrevLogIndex`, `XIndex` = first index with that term

The leader then sets `nextIndex` to:

- `XLen` if `XTerm == -1`
- its own last index with term `XTerm`, plus 1, if it has that term
- `XIndex` otherwise

## Working in git

- One branch per person per step, e.g. `lucy/2c-persist`. Merge to `master` through a pull
  request that one other person reads.
- `git pull` on `master` before starting something new. Merge small and often.
- `master` must always compile and keep passing the steps already finished.

## Running tests

From `ass4/`. You need Go, Podman or Docker; the script uses whichever it finds.

```bash
./test.sh 2A             # one part
./test.sh 2B 10          # ten times, several at once
./test.sh 2C 1 -race     # with the race detector
./test.sh TestBackup2B   # one test
```

Logs end up in `ass4/.testlogs/`. For debug output, set `Debug = true` in `util.go` and use
`DPrintf`; don't commit it switched on.

## If the instructions don't match the code

- Lab text says `SaveStateAndSnapshot()`: in our version it is `persister.Save(state, snapshot)`.
- Lab text says `~/6.824/src/raft`: for us it is `ass4/6.5840/src/raft`.
- `ass2/6.5840/src/raft` is the untouched original from Lab 2. Don't work there.
