# `scripts/demo.sh`

A script that shows the system surviving failures.

## Lines 1–5

```bash
#!/usr/bin/env bash
# Start the cluster, move money, kill the coordinator leader and a shard
# replica, and show that nothing is lost. Run from the repository root.
set -euo pipefail

```

`#!` chooses bash. `set -euo pipefail`: stop on any failing command, on an unset variable, or a failure anywhere in a pipe.

## Lines 6–8

```bash
kosh() { docker compose run --rm -T cli "$@"; }
say() { printf '\n== %s\n' "$*"; }

```

Two shell functions: `kosh` runs the client container (`--rm` deletes it after, `-T` no terminal, `"$@"` passes all arguments); `say` prints a heading.

## Lines 9–16

```bash
say "start the cluster"
docker compose up -d --build --wait

# A fresh suffix, so that running the demo twice does not reuse accounts.
id=$(date +%s)
a="alice-$id"
b="bob-$id"

```

Start the cluster, and make account names unique using the current time in seconds.

## Lines 17–24

```bash
say "open accounts and deposit 10000 paise"
kosh create "$a"
kosh create "$b"
kosh deposit "$a" 10000

say "transfer 2500"
kosh transfer "$a" "$b" 2500

```

Create two accounts, deposit 10,000 paise, transfer 2,500.

## Lines 25–28

```bash
say "kill the coordinator leader"
leader=$(kosh status | awk '/active=true/ {print substr($1, 2)}')
docker compose kill "c$leader"

```

Find the leader from `kosh status`: `awk` takes the line containing `active=true` and strips the first letter of its first word (`n1` → `1`). Kill container `c1` (the Raft id number matches the container number).

## Lines 29–31

```bash
say "transfer 1000 while it is down"
kosh transfer "$a" "$b" 1000

```

Transfer while the coordinator leader is down: another takes over.

## Lines 32–35

```bash
say "kill one replica of shard 0 as well"
docker compose kill s0n0
kosh transfer "$b" "$a" 500

```

Also kill one shard replica; the shard still has 2 of 3.

## Lines 36–39

```bash
say "bring both back"
docker compose start "c$leader" s0n0
docker compose up -d --wait

```

Restart both and wait until healthy.

## Lines 40–45

```bash
say "balances (expect 7000 and 3000) and the global invariant"
kosh balance "$a"
kosh balance "$b"
kosh check

say "done; 'docker compose down -v' removes the cluster and its data"
```

Print balances (10000 − 2500 − 1000 + 500 = 7000, and 2500 + 1000 − 500 = 3000) and the invariant check.
