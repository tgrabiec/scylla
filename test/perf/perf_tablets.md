# perf-tablets

`scylla perf-tablets` measures how tablet metadata scales: its size in memory and on
disk, copying and cloning it, saving and reading it, and applying changes to it through
group0. It runs a single-node `cql_test_env`, so no cluster is needed. Fabricated nodes
added through group0 stand in for the rest of the cluster.

```
build/release/scylla perf-tablets --nodes 30 --tables 1000 --tablets-per-table 64 \
    -c2 --cpuset 8-9 -m12G --unsafe-bypass-fsync 1 --kernel-page-cache 1
```

## What it does

Setup, not timed:

1. Disables the tablet load balancer, so tablets stay where the test puts them.
2. Adds `--nodes` normal nodes to the topology (`--rf` if 0), each with
   `--tokens-per-node` vnode tokens.
3. Creates `--tables` tables with `--tablets-per-table` tablets each, and builds a
   `tablet_metadata` that spreads `--rf` replicas of each tablet round-robin over the
   nodes. With `--nodes` equal to `--rf`, the local node holds a replica of every
   tablet.

Timed steps, in order, each reported on its own log line:

| Log line | What it times |
|---|---|
| `Copied in`, `Cleared in` | One `tablet_metadata::copy()` and `clear_gently()` on shard 0. |
| `Repeated tablet_metadata copy` / `clear` | The same, `--update-iterations` times; min, median, max. All maps are owned by shard 0, so this step makes no cross-shard calls. |
| `Saved in` | `save_tablet_metadata()` into `system.tablets`. |
| `Read in` | `read_tablet_metadata()` back. |
| `Read mutations in`, `Read required hosts in` | `read_tablet_mutations()`, `read_required_hosts()`. |
| `Size of group0 command via group0_update_collector` | Size of the whole tablet metadata as a group0 command, and the time to collect it. |
| `Applied whole tablet metadata to group0 in` | One group0 command carrying all tablets, `--group0-iterations` times. Covers raft commit, mutation apply, topology reload and `token_metadata` replication to all shards. |
| `Cloned token_metadata on all shards` | `clone_async()` of shard 0's `token_metadata` on every other shard, as a topology change does before installing it, `--update-iterations` times. Shows the cost of cross-shard round trips during the clone. |
| `Cleared token_metadata clones on all shards` | `clear_gently()` of those clones. |
| `Changed one tablet through group0` | `--update-iterations` group0 commands, each changing the replica set of one tablet (the shard of its first replica alternates, so an even count restores the original). Covers everything a tablet migration stage pays per command: raft commit, tablet map reload, `token_metadata` rebuild and clone on every shard, and a new effective replication map for every table on every shard. |
| `Disk space used by system.tablets` | Size of the table on disk. |
| `Tablet metadata reload` | Full `read_tablet_metadata()` against a partial `update_tablet_metadata()` driven by a change hint, after one intra-node migration. |

## Options

| Option | Default | Meaning |
|---|---|---|
| `--tables` | 8 | Number of tables. |
| `--tablets-per-table` | 16384 | Tablets per table. |
| `--rf` | 3 | Replicas per tablet. |
| `--nodes` | 0 (= `--rf`) | Nodes in the topology. Must be >= `--rf`. |
| `--tokens-per-node` | 256 | vnode tokens per node, so vnode keyspaces get a realistic ring. |
| `--group0-iterations` | 1 | Number of whole-metadata group0 commands. |
| `--update-iterations` | 200 | Iterations of the repeated copy, the all-shard clone and the one-tablet group0 change. Must be even. |
| `--command-max-mutation-size-mb` | collector default | Max size of one mutation in the group0 command; controls splitting. |
| `--schema-commitlog-segment-size-mb` | 256 | The raft command size limit is about a quarter of this; raise it to apply larger metadata as one command. |
| `--busy-shards` | off | Run a CPU hog on every shard during the copies, clones and group0 commands. |
| `--verbose` | off | Keep the standard log levels. Otherwise everything except `testlog` logs at `warn`. |

### --busy-shards

A message to an idle shard is handled within microseconds, so on an otherwise idle
node code that makes many sequential cross-shard calls looks cheap. In a loaded node
the target shard is usually running a task, and the reactor polls its smp queues only
between tasks, so each call waits for the running task quota to end.

`--busy-shards` starts a coroutine on every shard that spins until preempted, yields,
and repeats. It runs in its own scheduling group with 1 share, so it gets CPU only when
the shard would otherwise be idle: the timed work keeps its throughput, but every
cross-shard call lands on a busy shard and waits up to a task quota
(`--task-quota-ms`, 0.5 ms by default). Setup runs without the hog.

## Recommended scenarios

Run on release builds. For an A/B comparison, give each variant its own PGO profile
trained with the scenario being measured, alternate the variants across
rounds, and report the median of per-round ratios with [min, max].

### Tablet metadata size and storage

Defaults: few tables with many tablets.

```
scylla perf-tablets -c1
```

Look at the in-memory size, `Saved in`, `Read in`, the group0 command size and the
reload times.

### Topology change cost at scale

The per-command cost of a tablet migration stage in a large cluster: 30 nodes of 256
tokens, 1000 tables of 64 tablets (64k tablets, all replicated on this node). Needs about
3 GB per shard.

```
scylla perf-tablets --nodes 30 --tables 1000 --tablets-per-table 64 \
    --update-iterations 400 --group0-iterations 5 \
    -c2 --cpuset 8-9 -m12G --unsafe-bypass-fsync 1 --kernel-page-cache 1 \
    --blocked-reactor-notify-ms 2000000 --collectd 0
```

The main results are `Changed one tablet through group0` and
`Applied whole tablet metadata to group0`. The cost per command grows with the number of
tables (one effective replication map per table per shard), with the ring size
(`--nodes` x `--tokens-per-node`), and with the number of vnode keyspaces.

### Cross-shard latency

The same scenario on 8 shards, with and without `--busy-shards`:

```
scylla perf-tablets --nodes 30 --tables 1000 --tablets-per-table 64 \
    --update-iterations 40 --group0-iterations 3 \
    -c8 --cpuset 8-15 -m24G --unsafe-bypass-fsync 1 --kernel-page-cache 1 \
    --blocked-reactor-notify-ms 2000000 --collectd 0 [--busy-shards]
```

Compare `Cloned token_metadata on all shards`, `Applied whole tablet metadata` and
`Changed one tablet` between the two modes. A step that makes one cross-shard call per
table (for example a clone that copies each table's `foreign_ptr` from its owning shard)
gets slower by up to the number of tables times the task quota under `--busy-shards`;
a step that shares immutable state across shards barely changes.

### Profiling the group0 path

Record only the timed loop, so cycles per command are exact. Start recording once the
line before the loop is logged, stop at the loop's result line, and divide by
`--update-iterations`:

```
until grep -q 'Cleared token_metadata clones on all shards' run.log; do sleep 0.1; done
sudo perf record -C 8-15 -e cycles --call-graph lbr -F 4000 -o perf.data &
until grep -q 'Changed one tablet through group0' run.log; do sleep 0.1; done
sudo kill -INT $(pgrep -x perf)
```

With many tablets per shard, stopping the database at the end can take much longer than
the run itself; once the last result line is logged, the process can be killed.
