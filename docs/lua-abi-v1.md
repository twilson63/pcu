# Lua ABI v1

This document freezes the initial Lua process contract for the personal compute unit harness.

## Entry Point

Every process module must expose:

```lua
function handle(msg, state, env)
  -- return table
end
```

## Inputs

- `msg`: decoded message payload from the assigned AO message
- `state`: current materialized process state from the host snapshot
- `env`: host-provided execution context

## Env Shape

`env.process`
- `id`
- `moduleId`
- `schedulerId`
- `owner`

`env.message`
- `id`
- `assignmentId`
- `epoch`
- `nonce`

`env.runtime`
- `wasmPath`

## Return Value

The handler returns a table with optional fields:

```lua
{
  state = <table>,
  outbox = <array>,
  toolCalls = <array>,
  logs = <array>
}
```

- `state`: next process state; if omitted, previous state is retained
- `outbox`: emitted message intents for host classification and dispatch
- `toolCalls`: host-side tool intents
- `logs`: structured or plain values surfaced to the host

## Invariants

- The handler should be deterministic for the same `msg`, `state`, and `env`.
- The handler must not rely on hidden wall clock or random state.
- Host tool execution happens outside Lua; tool calls are intents only.
- State is serialized by the host, not by the process module.

## Compatibility Notes

- v1 uses `handle(msg, state, env)` as the stable contract.
- Earlier `handle(msg, state)` modules should be updated to accept `env` even if unused.
- Additional `env` fields may be added in future versions, but existing fields should remain stable.
