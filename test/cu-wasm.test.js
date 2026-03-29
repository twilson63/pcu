import test from "node:test";
import assert from "node:assert/strict";

import { createCuWasmAdapter } from "../src/adapters/cu-wasm.js";
import { runAssignedMessage } from "../src/core/runner.js";

function makeFixture() {
  return {
    runtimeState: {
      processId: "proc-1",
      moduleId: "mod-1",
      lastCommittedEpoch: 0,
      lastCommittedNonce: 0
    },
    snapshot: {
      snapshotId: "snap-proc-1-0-0",
      processId: "proc-1",
      epoch: 0,
      nonce: 0,
      stateEncoding: "json",
      stateBytes: JSON.stringify({ count: 0 }),
      stateHash: JSON.stringify({ count: 0 })
    }
  };
}

test("cu.wasm adapter can execute a deterministic increment message", async () => {
  const { runtimeState, snapshot } = makeFixture();
  const adapter = createCuWasmAdapter();
  const result = await runAssignedMessage({
    runtimeState,
    snapshot,
    assignedMessage: {
      processId: "proc-1",
      messageId: "msg-1",
      assignmentId: "asg-1",
      epoch: 1,
      nonce: 1,
      messageDataItem: { op: "inc", value: 2 }
    },
    adapter
  });

  assert.equal(result.status, "ok");
  assert.equal(JSON.parse(result.exportedState.stateBytes).count, 2);
});

test("cu.wasm adapter maps Lua process failures to deterministic_error", async () => {
  const { runtimeState, snapshot } = makeFixture();
  const adapter = createCuWasmAdapter();
  const result = await runAssignedMessage({
    runtimeState,
    snapshot,
    assignedMessage: {
      processId: "proc-1",
      messageId: "msg-2",
      assignmentId: "asg-2",
      epoch: 1,
      nonce: 1,
      messageDataItem: { op: "fail" }
    },
    adapter
  });

  assert.equal(result.status, "deterministic_error");
  assert.equal(result.error.code, "PROCESS_ERROR");
});

test("cu.wasm adapter can execute custom Lua module source", async () => {
  const { runtimeState, snapshot } = makeFixture();
  const adapter = createCuWasmAdapter();
  const result = await runAssignedMessage({
    runtimeState: {
      ...runtimeState,
      moduleSource: [
        "function handle(msg, state, env)",
        "  state = state or {}",
        "  state.total = (state.total or 10) + (msg.value or 0)",
        "  return { state = state, outbox = msg.emit or {}, logs = { 'custom', env.process.id } }",
        "end"
      ].join("\n")
    },
    snapshot: {
      ...snapshot,
      stateBytes: JSON.stringify({ total: 10 }),
      stateHash: JSON.stringify({ total: 10 })
    },
    assignedMessage: {
      processId: "proc-1",
      messageId: "msg-3",
      assignmentId: "asg-3",
      epoch: 1,
      nonce: 1,
      messageDataItem: {
        value: 5,
        emit: [{ targetProcessId: "proc-2", messageId: "child-1", op: "notify" }]
      }
    },
    adapter
  });

  assert.equal(result.status, "ok");
  assert.equal(JSON.parse(result.exportedState.stateBytes).total, 15);
  assert.equal(result.rawOutbox[0].targetProcessId, "proc-2");
  assert.equal(result.logs[0], "custom");
  assert.equal(result.logs[1], "proc-1");
});

test("cu.wasm adapter can load module source by moduleId", async () => {
  const { runtimeState, snapshot } = makeFixture();
  const adapter = createCuWasmAdapter({
    moduleLoader: async (moduleId) => {
      assert.equal(moduleId, "mod-from-registry");
      return [
        "function handle(msg, state, env)",
        "  state = state or {}",
        "  state.sum = (state.sum or 1) + (msg.value or 0)",
        "  return { state = state, logs = { 'registry', tostring(env.message.nonce) } }",
        "end"
      ].join("\n");
    }
  });
  const result = await runAssignedMessage({
    runtimeState: { ...runtimeState, moduleId: "mod-from-registry" },
    snapshot: { ...snapshot, stateBytes: JSON.stringify({ sum: 1 }), stateHash: JSON.stringify({ sum: 1 }) },
    assignedMessage: {
      processId: "proc-1",
      messageId: "msg-4",
      assignmentId: "asg-4",
      epoch: 1,
      nonce: 1,
      messageDataItem: { value: 6 }
    },
    adapter
  });

  assert.equal(result.status, "ok");
  assert.equal(JSON.parse(result.exportedState.stateBytes).sum, 7);
  assert.equal(result.logs[0], "registry");
  assert.equal(result.logs[1], "1");
});

test("cu.wasm adapter passes env metadata into Lua handlers", async () => {
  const { runtimeState, snapshot } = makeFixture();
  const adapter = createCuWasmAdapter();
  const result = await runAssignedMessage({
    runtimeState: {
      ...runtimeState,
      moduleSource: [
        "function handle(msg, state, env)",
        "  state = state or {}",
        "  state.last_process = env.process.id",
        "  state.last_epoch = env.message.epoch",
        "  state.last_module = env.process.moduleId",
        "  return { state = state, logs = { env.process.id, tostring(env.message.epoch), tostring(env.process.moduleId) } }",
        "end"
      ].join("\n")
    },
    snapshot,
    assignedMessage: {
      processId: "proc-1",
      messageId: "msg-env",
      assignmentId: "asg-env",
      epoch: 4,
      nonce: 2,
      messageDataItem: {}
    },
    adapter
  });

  const state = JSON.parse(result.exportedState.stateBytes);
  assert.equal(result.status, "ok");
  assert.equal(state.last_process, "proc-1");
  assert.equal(state.last_epoch, 4);
  assert.equal(state.last_module, "mod-1");
  assert.equal(result.logs[0], "proc-1");
});
