# pcu

Personal Compute Unit prototype.

`pcu` is a local-first AO harness built around a shared `cu.wasm` runtime. It treats the wasm image as the universal compute harness and keeps process memory, transport, checkpoints, and tools in the host.

Current prototype capabilities:

- run Lua process handlers through `cu.wasm`
- persist local process state, inbox, outbox, checkpoints, and module source
- ingest AO-shaped `Message` + `Assignment` envelopes
- submit messages through a scheduler-shaped HTTP flow
- classify outbox items as local, publish, cast, or tool
- publish AO-shaped remote messages
- checkpoint every 100 committed messages
- restore from checkpoint and replay remote tail messages
- use HyperBEAM- and Arweave-shaped adapter scaffolds from the CLI

This repo is proving the harness model first: deterministic local execution, replay, recovery, and transport boundaries.

## Why this exists

The goal is to build a personal compute unit that can run the same process model:

- in a CLI
- in a browser
- in a microVM

with:

- a shared wasm compute harness
- host-managed memory
- host-managed tools
- AO-compatible message envelopes
- local-first execution and recovery
- portable checkpoint publication

## Status

Implemented today:

- filesystem-backed local harness
- real `cu.wasm` adapter
- Lua ABI v1: `handle(msg, state, env)`
- module registry by `moduleId`
- persistent `replay`
- `restore-tail --replay`
- ANS-104-style checkpoint payload generation
- HyperBEAM/Arweave adapter scaffolds

Still stubbed/simplified:

- signed AO data item submission
- full ANS-104 byte serialization
- live protocol-specific response normalization against production endpoints
- browser and microVM runtimes

See `docs/architecture-note.md` for the full current boundary.

## Project layout

```text
bin/pcu.js                 CLI entrypoint
src/core/                  harness loop and deterministic runner
src/adapters/              wasm, HTTP, HyperBEAM, Arweave adapters
src/ao/                    AO envelopes, scheduler, checkpoint helpers
src/storage/               local filesystem store
docs/                      ABI and architecture notes
test/                      unit and CLI integration tests
```

## Install

```bash
npm install
```

Run tests:

```bash
npm test
```

## Quick start

Initialize a process:

```bash
node ./bin/pcu.js init --store .pcu-store --process proc-1 --state '{"count":0}'
```

Ingest a local message:

```bash
node ./bin/pcu.js ingest --store .pcu-store --process proc-1 --epoch 1 --nonce 1 --data '{"op":"inc","value":2}'
```

Process one step:

```bash
node ./bin/pcu.js step --store .pcu-store --process proc-1 --adapter cu
```

Inspect local state:

```bash
node ./bin/pcu.js status --store .pcu-store --process proc-1
```

Replay pending messages persistently:

```bash
node ./bin/pcu.js replay --store .pcu-store --process proc-1
```

Dry-run replay without committing:

```bash
node ./bin/pcu.js replay --store .pcu-store --process proc-1 --dry-run
```

## Lua modules

The runtime executes Lua modules with this stable ABI:

```lua
function handle(msg, state, env)
  state = state or {}
  state.count = (state.count or 0) + (msg.value or 1)
  return {
    state = state,
    outbox = {},
    toolCalls = {},
    logs = { "ok" }
  }
end
```

Register a module:

```bash
node ./bin/pcu.js register-module --store .pcu-store --module counter --lua-file ./process.lua
```

Create a process bound to that module:

```bash
node ./bin/pcu.js init --store .pcu-store --process proc-1 --module counter --state '{"count":0}'
```

See `docs/lua-abi-v1.md` for the full ABI.

## AO-style flows

Submit through a scheduler-shaped endpoint:

```bash
node ./bin/pcu.js submit --store .pcu-store --process proc-1 --scheduler-url http://127.0.0.1:3000 --message msg-1 --data '{"op":"inc","value":4}'
```

Ingest AO envelopes directly:

```bash
node ./bin/pcu.js ingest --store .pcu-store --ao-message '<json>' --ao-assignment '<json>'
```

## Checkpoints and recovery

Publish the latest checkpoint via raw HTTP:

```bash
node ./bin/pcu.js publish-checkpoint --store .pcu-store --process proc-1 --publish-url http://127.0.0.1:3000
```

Publish through an Arweave bundler-shaped endpoint:

```bash
node ./bin/pcu.js publish-checkpoint --store .pcu-store --process proc-1 --arweave-bundler http://127.0.0.1:3000
```

Restore from a checkpoint payload:

```bash
node ./bin/pcu.js restore-checkpoint --store .pcu-store --source-url http://127.0.0.1:3000/checkpoint
```

Restore from checkpoint plus tail and commit replayed state:

```bash
node ./bin/pcu.js restore-tail --store .pcu-store --process proc-1 --checkpoint-url http://127.0.0.1:3000/checkpoint --tail-url http://127.0.0.1:3000/tail --replay
```

## HyperBEAM / Arweave-shaped flags

Restore checkpoint through a HyperBEAM gateway shape:

```bash
node ./bin/pcu.js restore-checkpoint --store .pcu-store --process proc-1 --hb-gateway http://127.0.0.1:8734
```

Restore checkpoint + tail through HyperBEAM-shaped endpoints:

```bash
node ./bin/pcu.js restore-tail --store .pcu-store --process proc-1 --hb-gateway http://127.0.0.1:8734 --hb-scheduler http://127.0.0.1:8735 --replay
```

Push remote outbox messages through a HyperBEAM push endpoint:

```bash
node ./bin/pcu.js step --store .pcu-store --process proc-1 --hb-push http://127.0.0.1:8734
```

## Demo script

A simple demo flow is in:

- `scripts/demo-e2e.sh`

## Documentation

- `docs/architecture-note.md`
- `docs/lua-abi-v1.md`

## Development notes

- tests are currently the best executable spec for the prototype behavior
- the harness is strongest today on local correctness, replay, and recovery shape
- transport and cryptographic fidelity are the next big layers to harden
