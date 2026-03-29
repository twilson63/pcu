# PCU Prototype Architecture Note

This note describes the current boundary of the personal compute unit prototype, what is implemented, and what is still stubbed.

## Core Idea

The prototype is a local-first AO harness built around a shared `cu.wasm` runtime.

The host owns:

- message ingestion
- persistent process state
- ordered replay
- outbox dispatch
- checkpoint creation
- checkpoint restore
- transport adapters

The WASM runtime owns:

- deterministic Lua execution for one assigned message against one prior state snapshot

## Current Execution Model

For a committed message, the harness performs:

1. read current runtime cursor and snapshot
2. read next assigned message after the cursor
3. execute Lua via `cu.wasm`
4. persist next snapshot
5. persist outbox items
6. advance committed cursor
7. publish or locally enqueue outbox messages
8. create checkpoint every 100 committed messages

This flow is implemented in `src/core/harness.js`.

## Runtime Layer

The compute runtime is implemented in `src/adapters/cu-wasm.js`.

Current behavior:

- loads `vendor-cu/web/cu.wasm`
- provides host table functions expected by the wasm image
- loads process state from host snapshot bytes
- loads Lua module source from:
  - embedded `moduleSource`, or
  - module registry by `moduleId`
- calls `handle(msg, state, env)`
- exports updated state back to the host

The frozen Lua ABI is documented in `docs/lua-abi-v1.md`.

## Storage Layer

Filesystem storage is implemented in `src/storage/fs-store.js`.

It persists:

- assigned messages
- process runtime state
- state snapshots
- outbox items
- checkpoint records
- registered module source

This is the prototype source of truth for local recovery.

## AO Layer

AO envelope helpers are implemented in:

- `src/ao/envelopes.js`
- `src/ao/scheduler.js`
- `src/ao/checkpoints.js`

Current AO support includes:

- AO `Message` envelope creation
- AO `Assignment` envelope creation
- normalization of message + assignment into internal assigned-message records
- AO-style outbox publish payloads
- ANS-104-style checkpoint bundle payload generation

## Transport Layer

Current transport support is split into generic and protocol-specific adapters.

Generic:

- `src/adapters/http-publisher.js`

Protocol-specific scaffolds:

- `src/adapters/hyperbeam.js`
- `src/adapters/arweave.js`

Current CLI flags can use:

- `--hb-gateway`
- `--hb-scheduler`
- `--hb-push`
- `--arweave-bundler`
- fallback raw HTTP URLs

These adapters currently normalize realistic endpoint shapes, but they are still scaffolds rather than full production integrations.

## CLI Surface

The prototype CLI is implemented in `bin/pcu.js`.

Current commands:

- `init`
- `register-module`
- `ingest`
- `submit`
- `step`
- `replay`
- `publish-checkpoint`
- `restore-checkpoint`
- `restore-tail`
- `status`

Important current behavior:

- `replay` is persistent by default
- `replay --dry-run` is non-persistent
- `restore-tail --replay` restores, ingests newer tail messages, and commits replayed state

## What Is Real Right Now

- local-first stateful harness
- deterministic per-message execution via `cu.wasm`
- Lua modules loaded by `moduleId`
- AO-shaped ingress and publish payloads
- checkpoint publish payload generation
- remote checkpoint restore
- remote tail restore and replay
- HyperBEAM/Arweave adapter scaffolds

## What Is Still Stubbed

- signatures are not fully verified end-to-end
- AO messages are modeled as JSON objects, not signed binary data items
- scheduler submit is still simplified JSON, not full MU/DataItem flow
- HyperBEAM and Arweave adapters are realistic scaffolds, not full protocol clients
- checkpoint bundle publishing sends JSON-encoded payloads in the prototype path unless routed through bundler byte upload helpers
- no real transfer-tx handling yet
- no full ANS-104 serialization library yet
- no full tool result reinjection protocol beyond basic intent handling
- no browser runtime yet
- no microVM packaging yet

## Most Important Current Constraint

The prototype is strongest at local correctness and replay shape.

It is not yet strongest at:

- cryptographic AO compatibility
- production transport interoperability
- binary bundle/data item fidelity

That means the architecture is proven enough to validate the harness model, but not yet enough to claim complete AO network compatibility.

## Recommended Next Steps

1. replace simplified scheduler submit with signed AO data item submission
2. replace JSON checkpoint publish path with real ANS-104 byte serialization
3. add real gateway/scheduler response normalization against live endpoints
4. port the same host contracts to browser storage/network adapters
