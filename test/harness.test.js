import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import {
  processNextMessage,
  ingestAssignedMessage,
  drainLocalOutbox,
  drainPublishOutbox,
  processUntilIdle,
  replayFromCheckpoint
} from "../src/core/harness.js";
import { FsProcessStore } from "../src/storage/fs-store.js";

async function makeStore() {
  const root = await mkdtemp(path.join(tmpdir(), "pcu-harness-"));
  return new FsProcessStore(root);
}

async function seedProcess(store, processId = "proc-1") {
  await store.putProcessRuntimeState({
    version: 1,
    processId,
    moduleId: "mod-1",
    schedulerId: "sch-1",
    lastCommittedEpoch: 1,
    lastCommittedNonce: 1,
    latestCheckpointId: null,
    messageCountSinceCheckpoint: 0,
    updatedAt: "2026-03-27T00:00:00.000Z"
  });
  await store.putStateSnapshot({
    version: 1,
    snapshotId: `snap-${processId}-1-1`,
    processId,
    epoch: 1,
    nonce: 1,
    stateEncoding: "json",
    stateBytes: JSON.stringify({ count: 1 }),
    stateHash: `hash-${processId}-1`,
    createdAt: "2026-03-27T00:00:00.000Z"
  });
}

test("harness ingests assigned messages idempotently", async () => {
  const store = await makeStore();
  const record = {
    processId: "proc-1",
    messageId: "msg-2",
    assignmentId: "asg-2",
    epoch: 1,
    nonce: 2,
    messageDataItem: { hello: "world" },
    assignmentDataItem: { nonce: 2 }
  };

  const first = await ingestAssignedMessage(store, record);
  const second = await ingestAssignedMessage(store, record);

  assert.equal(first.messageId, second.messageId);
  const records = await store.getAssignedMessagesAfter("proc-1", 1, 0);
  assert.equal(records.length, 1);
});

test("harness processes next message and advances committed cursor", async () => {
  const store = await makeStore();
  await seedProcess(store);
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-2",
    assignmentId: "asg-2",
    epoch: 1,
    nonce: 2,
    messageDataItem: { op: "inc" },
    assignmentDataItem: { nonce: 2 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return {
        status: "ok",
        outbox: [{ targetProcessId: "proc-remote", messageId: "out-msg-1" }],
        toolCalls: [],
        logs: ["done"]
      };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 2 }),
        stateHash: "hash-2"
      };
    },
    async disposeRuntime() {}
  };

  const result = await processNextMessage({ processId: "proc-1", store, adapter });
  assert.equal(result.status, "committed");
  assert.equal(result.runtimeState.lastCommittedNonce, 2);

  const runtimeState = await store.getProcessRuntimeState("proc-1");
  const latestSnapshot = await store.getLatestStateSnapshot("proc-1");
  const outboxItems = await store.getPendingOutboxItems("proc-1");
  const remainingInbox = await store.getAssignedMessagesAfter("proc-1", 1, 2);

  assert.equal(runtimeState.lastCommittedNonce, 2);
  assert.equal(latestSnapshot.stateHash, "hash-2");
  assert.equal(outboxItems.length, 1);
  assert.equal(outboxItems[0].mode, "publish");
  assert.equal(remainingInbox.length, 0);
});

test("harness classifies local outbox items and enqueues them locally", async () => {
  const store = await makeStore();
  await seedProcess(store, "proc-1");
  await seedProcess(store, "proc-2");
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-2",
    assignmentId: "asg-2",
    epoch: 1,
    nonce: 2,
    messageDataItem: { op: "fanout" },
    assignmentDataItem: { nonce: 2 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return {
        status: "ok",
        outbox: [{ targetProcessId: "proc-2", messageId: "child-msg-1" }],
        toolCalls: [],
        logs: []
      };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 2 }),
        stateHash: "hash-2"
      };
    },
    async disposeRuntime() {}
  };

  const result = await processNextMessage({
    processId: "proc-1",
    store,
    adapter,
    hostedProcesses: new Set(["proc-1", "proc-2"])
  });

  assert.equal(result.status, "committed");
  const proc2Inbox = await store.getAssignedMessagesAfter("proc-2", 1, 1);
  assert.equal(proc2Inbox.length, 1);
  assert.equal(proc2Inbox[0].messageId, "child-msg-1");

  const pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 0);
});

test("harness can reconcile queued local outbox items after restart", async () => {
  const store = await makeStore();
  await seedProcess(store, "proc-1");
  await seedProcess(store, "proc-2");
  await store.putOutboxItems([
    {
      version: 1,
      outboxItemId: "out-recover-1",
      sourceProcessId: "proc-1",
      sourceMessageId: "msg-parent",
      targetProcessId: "proc-2",
      mode: "local",
      localAssignment: { epoch: 2, nonce: 1 },
      dataItem: { targetProcessId: "proc-2", messageId: "msg-child" },
      status: "queued_local",
      createdAt: "2026-03-27T00:00:00.000Z",
      lastAttemptAt: null,
      attemptCount: 0
    }
  ]);

  await drainLocalOutbox("proc-1", store);

  const proc2Inbox = await store.getAssignedMessagesAfter("proc-2", 1, 1);
  assert.equal(proc2Inbox.length, 1);
  assert.equal(proc2Inbox[0].messageId, "msg-child");

  const pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 0);
});

test("harness creates checkpoint on 100th committed message", async () => {
  const store = await makeStore();
  await seedProcess(store, "proc-1");
  await store.putProcessRuntimeState({
    version: 1,
    processId: "proc-1",
    moduleId: "mod-1",
    schedulerId: "sch-1",
    lastCommittedEpoch: 1,
    lastCommittedNonce: 99,
    latestCheckpointId: null,
    messageCountSinceCheckpoint: 99,
    updatedAt: "2026-03-27T00:00:00.000Z"
  });
  await store.putStateSnapshot({
    version: 1,
    snapshotId: "snap-99",
    processId: "proc-1",
    epoch: 1,
    nonce: 99,
    stateEncoding: "json",
    stateBytes: JSON.stringify({ count: 99 }),
    stateHash: "hash-99",
    createdAt: "2026-03-27T00:00:00.000Z"
  });
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-100",
    assignmentId: "asg-100",
    epoch: 1,
    nonce: 100,
    messageDataItem: { op: "inc" },
    assignmentDataItem: { nonce: 100 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return { status: "ok", outbox: [], toolCalls: [], logs: [] };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 100 }),
        stateHash: "hash-100"
      };
    },
    async disposeRuntime() {}
  };

  const result = await processNextMessage({ processId: "proc-1", store, adapter });
  assert.equal(result.status, "committed");
  assert.ok(result.checkpoint);
  assert.equal(result.checkpoint.nonce, 100);

  const latestCheckpoint = await store.getLatestCheckpoint("proc-1");
  const runtimeState = await store.getProcessRuntimeState("proc-1");
  assert.equal(latestCheckpoint.nonce, 100);
  assert.equal(runtimeState.messageCountSinceCheckpoint, 0);
});

test("harness can replay from latest checkpoint to current state", async () => {
  const store = await makeStore();
  await seedProcess(store, "proc-1");

  await store.putStateSnapshot({
    version: 1,
    snapshotId: "snap-100",
    processId: "proc-1",
    epoch: 1,
    nonce: 100,
    stateEncoding: "json",
    stateBytes: JSON.stringify({ count: 100 }),
    stateHash: "hash-100",
    createdAt: "2026-03-27T00:00:00.000Z"
  });
  await store.putCheckpointRecord({
    version: 1,
    checkpointId: "chk-100",
    processId: "proc-1",
    epoch: 1,
    nonce: 100,
    snapshotId: "snap-100",
    contentType: "application/octet-stream",
    contentEncoding: "json",
    stateHash: "hash-100",
    createdAt: "2026-03-27T00:00:00.000Z",
    status: "created"
  });
  await store.putProcessRuntimeState({
    version: 1,
    processId: "proc-1",
    moduleId: "mod-1",
    schedulerId: "sch-1",
    lastCommittedEpoch: 1,
    lastCommittedNonce: 101,
    latestCheckpointId: "chk-100",
    messageCountSinceCheckpoint: 1,
    updatedAt: "2026-03-27T00:00:00.000Z"
  });
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-101",
    assignmentId: "asg-101",
    epoch: 1,
    nonce: 101,
    messageDataItem: { op: "inc" },
    assignmentDataItem: { nonce: 101 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage(runtime, assignedMessage) {
      return {
        status: "ok",
        outbox: [],
        toolCalls: [],
        logs: [assignedMessage.messageId]
      };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 101 }),
        stateHash: "hash-101"
      };
    },
    async disposeRuntime() {}
  };

  const replay = await replayFromCheckpoint({ processId: "proc-1", store, adapter });
  assert.equal(replay.status, "ok");
  assert.equal(replay.replayedCount, 1);
  assert.equal(replay.snapshot.stateHash, "hash-101");
});

test("harness can process until idle and persist replayed state", async () => {
  const store = await makeStore();
  await seedProcess(store, "proc-1");
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-2",
    assignmentId: "asg-2",
    epoch: 1,
    nonce: 2,
    messageDataItem: { op: "inc" },
    assignmentDataItem: { nonce: 2 }
  });
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-3",
    assignmentId: "asg-3",
    epoch: 1,
    nonce: 3,
    messageDataItem: { op: "inc" },
    assignmentDataItem: { nonce: 3 }
  });

  let count = 1;
  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return { status: "ok", outbox: [], toolCalls: [], logs: [] };
    },
    async exportState() {
      count += 1;
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count }),
        stateHash: `hash-${count}`
      };
    },
    async disposeRuntime() {}
  };

  const result = await processUntilIdle({ processId: "proc-1", store, adapter });
  assert.equal(result.status, "ok");
  assert.equal(result.processedCount, 2);

  const runtimeState = await store.getProcessRuntimeState("proc-1");
  const snapshot = await store.getLatestStateSnapshot("proc-1");
  const remainingInbox = await store.getAssignedMessagesAfter("proc-1", 1, 3);

  assert.equal(runtimeState.lastCommittedNonce, 3);
  assert.equal(JSON.parse(snapshot.stateBytes).count, 3);
  assert.equal(remainingInbox.length, 0);
});

test("harness publishes remote outbox items after commit", async () => {
  const store = await makeStore();
  await seedProcess(store);
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-pub-1",
    assignmentId: "asg-pub-1",
    epoch: 1,
    nonce: 2,
    messageDataItem: { op: "notify" },
    assignmentDataItem: { nonce: 2 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return {
        status: "ok",
        outbox: [{ targetProcessId: "proc-remote", messageId: "remote-1" }],
        toolCalls: [],
        logs: []
      };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 2 }),
        stateHash: "hash-2"
      };
    },
    async disposeRuntime() {}
  };

  const published = [];
  const publisher = {
    async publish(item) {
      published.push(item.outboxItemId);
      return { id: `published-${item.outboxItemId}` };
    }
  };

  const result = await processNextMessage({ processId: "proc-1", store, adapter, publisher });
  assert.equal(result.status, "committed");
  assert.equal(result.publishAfter.published, 1);
  assert.equal(published.length, 1);

  const pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 0);
});

test("harness keeps failed publishes retryable", async () => {
  const store = await makeStore();
  await seedProcess(store);
  await store.putOutboxItems([
    {
      version: 1,
      outboxItemId: "out-publish-1",
      sourceProcessId: "proc-1",
      sourceMessageId: "msg-parent",
      targetProcessId: "proc-remote",
      mode: "publish",
      dataItem: { targetProcessId: "proc-remote", messageId: "remote-1" },
      status: "queued_publish",
      createdAt: "2026-03-27T00:00:00.000Z",
      lastAttemptAt: null,
      attemptCount: 0
    }
  ]);

  const failingPublisher = {
    async publish() {
      throw new Error("gateway down");
    }
  };

  const first = await drainPublishOutbox("proc-1", store, failingPublisher);
  assert.equal(first.failed, 1);

  let pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 1);
  assert.equal(pending[0].status, "failed");
  assert.equal(pending[0].attemptCount, 1);

  const succeedingPublisher = {
    async publish(item) {
      return { id: `published-${item.outboxItemId}` };
    }
  };

  const second = await drainPublishOutbox("proc-1", store, succeedingPublisher);
  assert.equal(second.published, 1);

  pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 0);
});

test("harness can retry safely after mid-commit failure without duplicating outbox", async () => {
  const store = await makeStore();
  await seedProcess(store);
  await ingestAssignedMessage(store, {
    processId: "proc-1",
    messageId: "msg-retry-1",
    assignmentId: "asg-retry-1",
    epoch: 1,
    nonce: 2,
    messageDataItem: { op: "notify" },
    assignmentDataItem: { nonce: 2 }
  });

  const adapter = {
    async createRuntime() {
      return { id: "runtime-1" };
    },
    async loadState() {},
    async applyAssignedMessage() {
      return {
        status: "ok",
        outbox: [{ targetProcessId: "proc-remote", messageId: "remote-1" }],
        toolCalls: [],
        logs: []
      };
    },
    async exportState() {
      return {
        stateEncoding: "json",
        stateBytes: JSON.stringify({ count: 2 }),
        stateHash: "hash-2"
      };
    },
    async disposeRuntime() {}
  };

  let failOnce = true;
  const originalPutProcessRuntimeState = store.putProcessRuntimeState.bind(store);
  store.putProcessRuntimeState = async (record) => {
    if (failOnce && record.lastCommittedNonce === 2) {
      failOnce = false;
      throw new Error("simulated crash during runtime-state commit");
    }
    return originalPutProcessRuntimeState(record);
  };

  await assert.rejects(
    processNextMessage({ processId: "proc-1", store, adapter }),
    /simulated crash/
  );

  let pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 1);
  assert.equal(pending[0].outboxItemId, "out-proc-1-msg-retry-1-0");

  const runtimeStateAfterFailure = await store.getProcessRuntimeState("proc-1");
  assert.equal(runtimeStateAfterFailure.lastCommittedNonce, 1);

  const retry = await processNextMessage({ processId: "proc-1", store, adapter });
  assert.equal(retry.status, "committed");

  pending = await store.getPendingOutboxItems("proc-1");
  assert.equal(pending.length, 1);
  assert.equal(pending[0].outboxItemId, "out-proc-1-msg-retry-1-0");

  const runtimeState = await store.getProcessRuntimeState("proc-1");
  assert.equal(runtimeState.lastCommittedNonce, 2);
});
