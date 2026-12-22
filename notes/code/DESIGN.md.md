# `DESIGN.md`

The design document: the text to reread before an interview.

## Lines 1–15

````markdown
# Kosh design

## Picture

```
 kosh / koshbench
        |  gRPC
        v
 coordd x3  (one Raft group; only the leader runs 2PC; replicates the decision log)
    |                    |
    |  gRPC              |  gRPC
    v                    v
 shard 0: shardd x3   shard 1: shardd x3   (one Raft group each; replicate the ledger)
```

````

The picture: clients talk to a coordinator group, which talks to shard groups. All three kinds of group are Raft groups of three.

## Lines 16–26

````markdown
## Layers

1. **State machine** (`internal/ledger`): no clocks, randomness, I/O or
   goroutines. The same commands in the same order give the same state, which
   is what Raft needs.
2. **Replication** (`internal/replica`, `raftshard`, `coordlog`): a command
   takes effect once a majority of a group has stored it.
3. **Atomicity across shards** (`internal/shard`): two-phase commit.
4. **Transport** (`internal/rpc`): gRPC with JSON messages; clients find the
   leader from "not leader" hints.

````

Four layers: deterministic state machine, replication, atomicity across shards, transport. Be able to say what each one does **not** do.

## Lines 27–37

````markdown
## A cross-shard transfer

1. Log `BEGIN` to the coordinator group.
2. `PrepareDebit` on the source shard moves the amount from balance to held.
3. `PrepareCredit` on the destination checks the account and reserves headroom.
4. Log `DECISION` (commit or abort). This is the point of no return.
5. `Commit` or `Abort` on the source, then the destination.
6. Log `DONE`.

Same-shard transfers skip all of this: they are one command in one Raft log.

````

The six steps of a cross-shard transfer. Step 4 is the point of no return. Learn this by heart.

## Lines 38–49

````markdown
## What happens on failure

| Failure | Result |
|---|---|
| A shard follower dies | Nothing visible; 2 of 3 still commit |
| A shard leader dies | A new leader is elected; the caller retries with the same key |
| Coordinator dies before `DECISION` is logged | The new leader aborts; held money returns |
| Coordinator dies after `DECISION` | The new leader re-sends the decision |
| Client gets a timeout | Outcome unknown; retry with the same key |
| Abort reaches a shard before the prepare | A tombstone makes the late prepare fail |
| Two of three replicas of a group die | That group stops until one returns; no data is lost |

````

The failure table: for each thing that breaks, what happens.

## Lines 50–59

````markdown
## Choices and their cost

| Choice | Why | Cost |
|---|---|---|
| 2PC over Raft groups | Atomic across shards, and neither coordinator nor participant is a single machine | 4 ledger writes and 3 log writes per cross-shard transfer |
| Presumed abort | An undecided transaction can safely be aborted | A crash can abort a transfer that would have succeeded |
| Hash routing | No lookup table to keep consistent | The shard count is fixed; changing it would move accounts |
| Static Raft membership | Simple | Cannot add or replace replicas while running |
| JSON over gRPC | No code generation between nodes | Larger and slower than protobuf; no schema file |

````

Design choices and what each one costs. Interviewers care more about the cost column.

## Lines 60–78

````markdown
## Known limitations

- No authentication, authorisation or TLS.
- Idempotency keys, the transaction table and the decision log grow forever.
- Key reuse is only detected where the key is stored: on the shard that saw it,
  or in the decision log for cross-shard transfers. Reusing one key for two
  *different* requests that land in different places is not caught. Retries of
  the *same* request are always safe.
- A new coordinator leader does not serve until it has finished every
  unfinished transaction. If one of them needs a shard with no quorum, all
  requests wait, including those for healthy shards.
- One coordinator leader handles all traffic, so adding shards does not add
  coordinator capacity.
- While a cross-shard transfer is in flight, its amount shows in neither
  account's balance.
- `CheckGlobal` pauses writes for a consistent cut; that pause lives in the
  active coordinator and would not work with several coordinators.
- There is no minting control: anyone who can reach the API can deposit.

````

Known limitations. Say these yourself before you are asked.

## Lines 79–92

````markdown
## Measured performance

`koshbench -workers 16 -accounts 100 -duration 20s` against the Compose
cluster, all 9 containers and the load generator on one 4-core virtual
machine (one run):

| Measure | Value |
|---|---|
| Transfers | 11,442, all committed, about half cross-shard |
| Throughput | 571 transfers/s |
| Latency | p50 27 ms, p95 61 ms, p99 72 ms |

This shows the order of magnitude on one machine, not what the design would do
on separate machines.
````

One measurement on one machine. Quote it only with that context.
