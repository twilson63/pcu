import test from "node:test";
import assert from "node:assert/strict";

import { runAssignedMessage } from "../src/core/runner.js";

function makeFixture() {
  const runtimeState = {
    processId: "proc-1",
    moduleId: "mod-1",
    lastCommittedEpoch: 1,
    lastCommittedNonce: 1
  };

  const snapshot = {
    snapshotId: "snap-1",
    processId: "proc-1",
    epoch: 1,
    nonce: 1,
    stateEncoding: "json",
    stateBytes: "{\"count\":1}",
    stateHash: "hash-1"
  };

  const assignedMessage = {
    messageId: "msg-2",
    assignmentId: "asg-2",
    processId: "proc-1",
    epoch: 1,
    nonce: 2,
    messageDataItem: { value: 2 },
    assignmentDataItem: { nonce: 2 }
  };

  return { runtimeState, snapshot, assignedMessage };
}

test("runner returns normalized success result", async () => {
  const { runtimeState, snapshot, assignedMessage } = makeFixture();
  const calls = [];
  const adapter = {
    async createRuntime(meta) {
      calls.push(["createRuntime", meta.processId]);
      return { id: "runtime-1" };
    },
    async loadState(runtime, loadedSnapshot) {
      calls.push(["loadState", runtime.id, loadedSnapshot.snapshotId]);
    },
    async applyAssignedMessage(runtime, message) {
      calls.push(["applyAssignedMessage", runtime.id, message.messageId]);
      return {
        status: "ok",
        outbox: [{ targetProcessId: "proc-2" }],
        toolCalls: [{ tool: "clock.now" }],
        logs: ["ok"]
      };
    },
    async exportState(runtime) {
      calls.push(["exportState", runtime.id]);
      return {
        stateEncoding: "json",
        stateBytes: "{\"count\":2}",
        stateHash: "hash-2"
      };
    },
    async disposeRuntime(runtime) {
      calls.push(["disposeRuntime", runtime.id]);
    }
  };

  const result = await runAssignedMessage({ runtimeState, snapshot, assignedMessage, adapter });

  assert.equal(result.status, "ok");
  assert.equal(result.stateHash, "hash-2");
  assert.deepEqual(result.rawOutbox, [{ targetProcessId: "proc-2" }]);
  assert.deepEqual(result.rawToolCalls, [{ tool: "clock.now" }]);
  assert.deepEqual(calls, [
    ["createRuntime", "proc-1"],
    ["loadState", "runtime-1", "snap-1"],
    ["applyAssignedMessage", "runtime-1", "msg-2"],
    ["exportState", "runtime-1"],
    ["disposeRuntime", "runtime-1"]
  ]);
});

test("runner normalizes deterministic failures", async () => {
  const { runtimeState, snapshot, assignedMessage } = makeFixture();
  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return {
        status: "deterministic_error",
        logs: ["boom"],
        error: { code: "PROCESS_ERROR", message: "bad handler" }
      };
    },
    async disposeRuntime() {}
  };

  const result = await runAssignedMessage({ runtimeState, snapshot, assignedMessage, adapter });
  assert.equal(result.status, "deterministic_error");
  assert.equal(result.error.code, "PROCESS_ERROR");
  assert.deepEqual(result.rawOutbox, []);
  assert.deepEqual(result.rawToolCalls, []);
});

test("runner reports runtime exceptions", async () => {
  const { runtimeState, snapshot, assignedMessage } = makeFixture();
  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {
      throw new Error("corrupt snapshot");
    },
    async disposeRuntime() {}
  };

  const result = await runAssignedMessage({ runtimeState, snapshot, assignedMessage, adapter });
  assert.equal(result.status, "runtime_error");
  assert.equal(result.error.code, "RUNTIME_EXCEPTION");
});

test("runner rejects stale or mismatched messages before eval", async () => {
  const { runtimeState, snapshot, assignedMessage } = makeFixture();
  const adapter = {
    async createRuntime() {
      throw new Error("should not be called");
    }
  };

  const staleResult = await runAssignedMessage({
    runtimeState,
    snapshot,
    assignedMessage: { ...assignedMessage, nonce: 1 },
    adapter
  });
  assert.equal(staleResult.status, "runtime_error");
  assert.equal(staleResult.error.code, "STALE_MESSAGE");

  const mismatchResult = await runAssignedMessage({
    runtimeState,
    snapshot,
    assignedMessage: { ...assignedMessage, processId: "proc-9" },
    adapter
  });
  assert.equal(mismatchResult.status, "runtime_error");
  assert.equal(mismatchResult.error.code, "PROCESS_MISMATCH");

  const snapshotMismatchResult = await runAssignedMessage({
    runtimeState,
    snapshot: { ...snapshot, nonce: 9 },
    assignedMessage,
    adapter
  });
  assert.equal(snapshotMismatchResult.status, "runtime_error");
  assert.equal(snapshotMismatchResult.error.code, "SNAPSHOT_CURSOR_MISMATCH");
});
