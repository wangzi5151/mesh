# Mesh — Personal AI Mesh

> **中文** — [README.md](README.md)

[![CI](https://github.com/wangzi5151/mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/wangzi5151/mesh/actions/workflows/ci.yml)
[![Python 3.8+](https://img.shields.io/badge/python-3.8%2B-blue)](https://www.python.org/)
[![Zero dependencies](https://img.shields.io/badge/deps-0-brightgreen)](#development)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

> You have a phone, an old laptop and a Raspberry Pi, each running a different AI agent,
> none of them aware of each other. Mesh connects them into one network:
> **split a big task into a DAG, whoever is idle picks it up, each agent works in its own
> machine's directory, changes are collected and distributed as binary deltas —
> watch everything from a web page on your phone.**

```
              ┌─────────────────────────────────────────┐
              │  hub (any always-on machine)             │
              │  heartbeats · dispatch · collection · UI │
              └───┬──────────────┬──────────────┬────────┘
                  │  same LAN    │              │
          ┌───────┴──────┐ ┌─────┴────────┐ ┌───┴─────────┐
          │ phone        │ │ old laptop   │ │ RPi         │
          │ Termux+proot │ │ local LLM    │ │ file store  │
          │ mesh node    │ │ mesh node    │ │ mesh node   │
          └──────────────┘ └──────────────┘ └─────────────┘
```

## What it does

Mesh is a **scheduling layer**, not another agent. It does not train models, does not
replace your agents, and is not a cloud service. Three things, done properly:

| Capability | Problem it solves | Implementation |
|---|---|---|
| **Uniform addressing** | Five agents have five ways to say "where the file is" | `mesh://node/env:root/path`, one syntax for the whole network |
| **Capability scheduling** | You don't know which machine is idle or can run this | Each node reports CPU/memory/tools/model/tags; jobs are scored against requirements |
| **Job queue** | Phone sleeps, power dies, a job crashes halfway | SQLite WAL queue + leases + crash recovery; resume after reconnect |

## Install

```sh
pip install mesh-net        # or clone and run: python3 -m mesh.cli --help
```

Python 3.8+, **zero third-party dependencies at runtime** (the target environment is
proot on Android — where `pip install cryptography` first makes you despair at the
build step for half an hour).

## Five-minute tour

```sh
python3 tools/demo.py
```

Two nodes + one control plane, a 3-job DAG, two rounds. Artifacts are collected back
and pushed on to the second machine — only the 9.5 KB that actually changed:

```
t1   done    wrote a.txt (9600 B)   delivered full (24000 B / 24000 B)
t2   done    wrote a.txt (9604 B)   delivered delta (9567 B / 24010 B)   ← 61% saved
t3   done    wrote b.txt (5 B)      delivered full (13 B / 13 B)
```

## Addressing

```
mesh://node-a/ubuntu:project/src/main.py
       └─ node ─┘└ env ┘└root┘└── path ──┘
```

The `root` is the key design point: an agent can only touch files **inside declared
directories**, and what a job may write is decided by its `write` globs. Anything
outside is refused wholesale.

## Task graph

A plan is one JSON file:

```json
{
  "project": "blog",
  "sync": ["mesh://laptop/work"],
  "tasks": [
    {"id": "outline", "prompt": "make an outline", "write": ["outline.md"]},
    {"id": "draft", "deps": ["outline"], "prompt": "write the draft", "write": ["draft.md"]},
    {"id": "cover", "req": {"tags": ["gpu"]}, "write": ["cover.png"]}
  ]
}
```

- `sync` — where this job's changed files should also be delivered (see below)
- `req` — node requirements: `tags` / `min_cores` / `tools` / `agent` / `root`
- plans with un-ordered write conflicts are **rejected at submit** — two agents editing
  the same region in parallel is silent data corruption

## Artifact distribution

After a job finishes: **run → collect → push → persist**. Files are transferred with
rsync-style binary deltas (Adler-32 rolling checksum + sha256), so editing 200 bytes
in a 10 MB file moves 200 bytes to every target.

**Consistency check before every push.** A baseline table remembers exactly which
content we last delivered to each target. If the target's file was changed by someone
else (or was never ours), the target's `on_conflict` policy decides:
`overwrite` (default — push but report the conflict), `skip` (leave it alone),
`fail` (error out, wait for a human). Deletions are guarded the same way.

**Failed delivery is not a failed job** — the change is already on the source machine.
Failed deliveries go to a retry table with exponential backoff (30s → 10min, 10 tries),
and never re-run the job itself.

## Scheduling semantics

Five steps per `Hub.tick()`: reap expired leases → heartbeats → dispatch → finalize
(collect + push) → retry pending deliveries. Three deliberate decisions documented in
the README (Chinese): pick the node *before* leasing the job; lease must exceed
dispatch timeout; per-round accounting per node.

## Security model

- Tokens are per-project with `read`/`submit`/`cancel`/`admin` permissions
- Path fences with realpath resolution; out-of-scope writes are rolled back
- Optional TLS; multi-tenant token isolation
- Node passwords are stored in plaintext in the queue file (the hub needs them to
  connect) — the DB file is `0600`; put it on an encrypted volume if that matters

## Development

```sh
make test     # python3 -m unittest discover -s tests -v
make lint     # zero-third-party-dependency check (hard CI gate)
make demo     # end-to-end demo
```

595 tests, all on real paths: the scheduler tests really start HTTP servers and nodes,
really dispatch jobs, really write files. Mocking out the network can't reach the
failure paths — and the failure paths are exactly where this kind of code is wrong
(nodes dropping, leases expiring, out-of-scope writes, duplicate execution).

## License

MIT. The Chinese README has the full documentation: [README.md](README.md).
