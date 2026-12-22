#!/usr/bin/env bash
# Start the cluster, move money, kill the coordinator leader and a shard
# replica, and show that nothing is lost. Run from the repository root.
set -euo pipefail

kosh() { docker compose run --rm -T cli "$@"; }
say() { printf '\n== %s\n' "$*"; }

say "start the cluster"
docker compose up -d --build --wait

# A fresh suffix, so that running the demo twice does not reuse accounts.
id=$(date +%s)
a="alice-$id"
b="bob-$id"

say "open accounts and deposit 10000 paise"
kosh create "$a"
kosh create "$b"
kosh deposit "$a" 10000

say "transfer 2500"
kosh transfer "$a" "$b" 2500

say "kill the coordinator leader"
leader=$(kosh status | awk '/active=true/ {print substr($1, 2)}')
docker compose kill "c$leader"

say "transfer 1000 while it is down"
kosh transfer "$a" "$b" 1000

say "kill one replica of shard 0 as well"
docker compose kill s0n0
kosh transfer "$b" "$a" 500

say "bring both back"
docker compose start "c$leader" s0n0
docker compose up -d --wait

say "balances (expect 7000 and 3000) and the global invariant"
kosh balance "$a"
kosh balance "$b"
kosh check

say "done; 'docker compose down -v' removes the cluster and its data"
