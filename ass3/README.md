# Assignment 3 · Distributed text storage

Start in `chord/routing.go` to implement the basic lookup. The scaffold runs the CLI, a TCP RPC server per node, three maintenance timers and in-memory file RPCs. The distributed algorithms are exercises. A joining process contacts its seed and prints **join pending** while `Ring.Join` is a stub. A healthy container means its TCP listener is reachable. `PrintState` works immediately. File commands report the unfinished routing method until you implement owner lookup.

## How the code connects

| File | Role |
| --- | --- |
| `cmd/node/config.go` | Validates the lab flags, hashes the advertised endpoint and handles the optional ID override. |
| `cmd/node/main.go` | Selects a router, registers RPC handlers, starts or joins a ring, schedules maintenance and dispatches stdin commands. |
| `chord/ring.go` | Shared node identity, predecessor, bounded successor list, primary files, join, stabilization, key handoff and replication hooks. |
| `chord/routing.go` | The `Router` contract and the basic Chord implementation. Owns the 1-based finger table, local routing step and iterative lookup. |
| `chord/rpc.go` | Bounded TCP calls plus `Ring.Neighbors`, `Ring.Notify`, `Ring.Get` and `Ring.Put`. |
| `kademlia/node.go` | The bonus implementation of the same router. Owns 160 k-buckets, concurrent XOR lookup and the final ring walk. |

```text
StoreFile /samples/Hello.txt → read local file → Hash("Hello.txt") ─┐
Lookup Hello.txt             →                   Hash("Hello.txt") ─┴→ Router.FindOwner
    chord      → repeat Chord.FindSuccessor → successor or closest preceding finger
    kademlia   → FindClosest → concurrent Kademlia.FindNode calls → WalkToOwner
both return the clockwise successor → Ring.Put for StoreFile, Ring.Get for Lookup
```

1. **Chord routing.** Implement `Between`, `FingerStart`, `ClosestPrecedingNode`, `FindSuccessor` and `FindOwner`. Handle a singleton, exact IDs, wraparound and stale hints. The RPC server answers one step. The caller follows hints and stops on a final answer, a cycle or its hop limit.
2. **Membership.** Implement `Join`, `Stabilize`, `Notify`, `FixFingers` and `CheckPredecessor`. Seed a joiner's table through `Router.Observe`, then use the selected router to find its successor. `Create` already points each successor and each Chord finger at self. The CLI drives the three timers from `--ts`, `--tff` and `--tcp`.
3. **Storage under churn.** Call `TransferKeys` when a new predecessor takes ownership. Verify an upload before a join can still be retrieved afterward. For the robust-storage bonus, distinguish replica records from primary files, extend the RPCs for replica writes, call `Replicate` after a primary write and `RepairReplicas` when membership changes.
4. **Hybrid routing.** Build `BucketIndex`, `Observe`, `FindNode`, `FindClosest`, `WalkToOwner` and bucket refresh. The hybrid embeds the same `chord.Ring` and uses the same file handlers. Its closest XOR contact is the starting point for the final search for the clockwise owner. Initial choices are a bucket capacity of 20 and at most 3 concurrent probes. See the [Chord paper, section IV](https://people.eecs.berkeley.edu/~istoica/papers/2003/chord-ton.pdf) and the [Kademlia paper, section 2](https://pdos.csail.mit.edu/~petar/papers/maymounkov-kademlia-lncs.pdf).

## Run the eight-client demo

From `ass3/` in Linux or WSL with Docker Compose:

```sh
docker compose build node1
sh demo.sh
```

The tmux helper opens eight panes with start-and-attach commands prefilled. Press Enter in the node1 pane first, then start peers individually. Within tmux, click a pane if mouse support is enabled, or use Ctrl-B followed by an arrow key. For manual control, these are equivalent shell commands:

```sh
docker compose up -d node1
docker compose up -d node2
docker compose attach node2
```

Type these into an attached **node**. Paths for `StoreFile` are inside that container. The included sample directory is mounted read-only on every node.

```text
PrintState
StoreFile /samples/Hello.txt
Lookup Hello.txt
```

Detach with Ctrl-P then Ctrl-Q. To start all eight together, run `docker compose up -d --wait`. From a shell, use `docker compose kill node4` to simulate a crash, `docker compose start node4` to restart it and `docker compose attach node4` to resume its console. The local store is in memory. Restarting a node clears its local files.

To switch the whole cluster to the hybrid, run the following in the same shell. Stable IPs preserve node IDs between the two runs. Keep one protocol per cluster.

```sh
docker compose down
export PROTOCOL=kademlia
docker compose up -d --wait
docker compose attach node1
```

Finish with `docker compose down` and `unset PROTOCOL`. Compose uses the private subnet `172.30.53.0/24` with peers at `.11` through `.18` on port 4170.

## Test and compare

```sh
go test -race ./...                          # local Go 1.22+
docker compose --profile test run --build --rm test
```

The starter tests exercise flag validation, startup and state output for both modes, and file commands against a real TCP file server with a predetermined owner. Use these checks as you fill the protocol stubs:

| Stage | Check on live nodes |
| --- | --- |
| Create | On node1, inspect `PrintState`. All successor slots and fingers refer to node1. Repeated adjacent entries are printed once. |
| Join and route | Start the other peers one at a time. Check successor and finger entries against the sorted IDs after stabilization. Store on one client and look up the same basename from another. |
| Handoff and failure | Upload before a join that changes the key's owner. Look up after the join. Kill a non-owner and check lookup again. For replication, repeat after killing the owner. |
| Compare | Use the same nodes, start order, filenames and requesting clients in both modes. Wait for steady routing tables. Collect successful `route` lines using `docker compose logs --no-log-prefix`. |

Compose enables `-metrics`. Each command reports owner-discovery elapsed time, lookup rounds, routing RPCs and final ring-walk steps. Fill `LookupStats` in the routing TODOs. Compare median and worst-case latency and ring steps over the same lookups. Include keys near wraparound and cases where the closest XOR contact differs from the Chord owner.

## Run without Compose

In two shells, from `ass3/`:

```sh
go run ./cmd/node -a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
go run ./cmd/node -a 127.0.0.1 -p 4171 --ja 127.0.0.1 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

Use `-mode kademlia` on both commands for the bonus router and `-i` for a decimal or `0x`-prefixed 160-bit identifier. For the multi-machine bonus on Linux, build the image on each host and use `docker run --rm -it --network host ass3-node:local` followed by the same flags. Bind `-a` to that host's reachable private IP, point `--ja` and `--jp` at the seed, and allow the selected TCP port between participating hosts. The lab scaffold uses unauthenticated TCP RPC on the demo network.
