# Interview questions and answers

Say the answer in your own words. If you cannot explain the line of code behind
an answer, open the note and learn it, or do not claim it.

Be honest about authorship if asked: say which parts you wrote and which you
built with an AI assistant. An interviewer who hears a memorised answer will
ask "why" twice more.

## Overview

**Explain the project in 30 seconds.**
A payments ledger split into two shards, each replicated on three nodes with
Raft. Transfers across shards use two-phase commit, with a coordinator whose
decision log is also replicated with Raft. It is tested by killing processes and
cutting network links and checking that money is exactly conserved. It is a
learning project: no auth, no TLS.

**Did you implement Raft?**
No. I used `hashicorp/raft`. What is mine is the state machine it drives, the
snapshot/restore code, the leader-following client, and 2PC on top.

**Why is it "UPI-style"?**
Only the problem shape: moving money between accounts with retries and
failures. It does not speak UPI or talk to any bank.

## Correctness

**A client times out. What does it do?**
Retries with the same idempotency key. The outcome is unknown, not failed.

**Where is the idempotency key stored, and why there?**
In the shard's replicated state, so a new leader remembers it. Cross-shard keys
are also the transaction id in the coordinator's decision log.

**Same key, different request?**
Refused with `KEY_REUSE` where the key is stored. It is **not** caught if the
two requests land in different places (different shards, both same-shard). A
global key table would fix it, at the cost of another replicated write.

**Why integers for money?** Floating point cannot represent most decimals exactly.

**Why must the state machine be deterministic?**
Every replica replays the same log. A clock or random number would make copies differ.

**Why not iterate over a map when producing output in the state machine?**
Go randomises map order. Anything replicas compare must not depend on it.

## Raft

**What happens when a leader dies?**
Followers miss heartbeats, one starts an election with a higher term, a
majority votes. Writes fail briefly; clients retry.

**Why 3 replicas? Why not 2 or 4?**
A majority of 3 is 2, so one can fail. With 2, a majority is 2: no failure
tolerated. 4 needs 3, so it tolerates one, the same as 3, at more cost.

**Can a partitioned old leader corrupt data?**
No: it cannot reach a majority, so nothing it proposes commits. It could serve
a stale read, which is why reads call `VerifyLeader` and `Barrier`.

**How does a follower that was down catch up?**
The leader sends the missing log entries, or a snapshot if they were deleted.

**What survives a restart?** The Raft log (BoltDB) and snapshots on disk.

## Two-phase commit

**Walk me through a cross-shard transfer.**
Log BEGIN; PrepareDebit (balance → held); PrepareCredit (check account and
headroom); log DECISION; commit debit, then credit; log DONE.

**What if the coordinator dies after prepare?**
No decision is logged, so the new leader logs abort and releases the held money.

**After the decision?** The new leader reads it and re-sends it. Commit is idempotent.

**Can the old and new coordinator decide differently?**
No. The decision goes through the coordinator's Raft log, where the first
decision wins. A loser gets an error and does not act on its own choice.

**Abort arrives before prepare?** The shard writes a tombstone, so the late prepare is refused.

**2PC is blocking. Is yours?**
Partly. Coordinator failure is covered by replication. But if a shard has no
majority, transactions touching it wait, and a *new* coordinator leader does
not serve anything until it has finished all unfinished transactions. That last
part is a real weakness. The fix would be to serve immediately and recover in
the background, locking only the affected transactions.

**Why not a saga?** A saga commits each step and undoes with compensating
actions, so others can see intermediate states. For balances I wanted funds
reserved and never spendable twice.

**Why not one Raft group for everything?** Simpler, and honestly enough for
this load. Sharding is here to spread writes and to learn cross-shard atomicity.

## Performance

**How fast is it?**
571 transfers/s, p50 27 ms, p99 72 ms: one 20-second run, 16 workers, all nine
containers plus the load generator on one 4-core VM. It says little about real
hardware.

**What is the bottleneck?**
I have not profiled it, so I don't know. Candidates: disk syncs per Raft write
(4 ledger and 3 decision-log writes per cross-shard transfer), the single
coordinator leader, JSON encoding. I would profile before changing anything.

**Would more shards help?** Shard write capacity, yes; the single coordinator
stays a limit. I have not measured it.

## Testing

**How do you know it works?**
I don't *know* it in the sense of a proof. Tests run real processes, SIGKILL
them, cut links through TCP proxies, crash the coordinator at named steps, and
compare every balance with what the outcomes imply.

**What don't the tests cover?**
Disk corruption or a lying fsync, real power loss, clock jumps, packet delay and
reordering, one-way partitions, long-running soak. There is no formal model and
no linearizability checker such as Porcupine.

**Tell me about a bug you found.** (All real; read the code before telling them.)

1. *Acknowledged entry lost in the file-based decision log.* A crash left a torn
   last line; the next append was glued onto it, so on reload a confirmed entry
   vanished. Fix: end the torn line before appending (`endTornLine`). This log is
   used by the in-process setup, not by the Raft cluster.
2. *Client stuck on a follower.* The CLI used ids `c0..c2`, the cluster's Raft
   ids were `n0..n2`; the "leader is n1" hint matched nothing and the client
   retried the same node until timeout. Fix: fall through to the next node, and
   align the ids.
3. *A test that could not fail.* A held-funds test transferred to an account
   that did not exist, so it was refused for the wrong reason.
4. *Flaky tests.* A chaos test finished before enough leaders were killed; an
   end-to-end test took ports that the OS also handed to outgoing connections.

## Limits and next steps

**What would you need before real money?**
Authentication, authorisation and TLS; control over who may deposit; expiry for
idempotency keys and compaction of the decision log; membership changes; audit
history (double-entry records, which this does not have); monitoring and alerts;
backups; and regulatory work.

**Why is money "missing" mid-transfer?**
It is in held or in transit, which neither account's balance shows.

**What is the `-crash-dir` flag?**
A test-only way to make the coordinator die at a named step. It ships in the
binary, which a production build should not do.
