import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { FsProcessStore } from "../src/storage/fs-store.js";

async function makeStore() {
  const root = await mkdtemp(path.join(tmpdir(), "pcu-store-"));
  return new FsProcessStore(root);
}

test("store writes assigned messages idempotently and returns ordered tail", async () => {
  const store = await makeStore();
  const first = {
    version: 1,
    processId: "proc-1",
    messageId: "msg-1",
    assignmentId: "asg-1",
    epoch: 1,
    nonce: 1,
    status: "persisted"
  };
  const second = {
    version: 1,
    processId: "proc-1",
    messageId: "msg-2",
    assignmentId: "asg-2",
    epoch: 1,
    nonce: 2,
    status: "persisted"
  };

  await store.putAssignedMessage(second);
  await store.putAssignedMessage(first);
  const duplicate = await store.putAssignedMessage(first);

  assert.equal(duplicate.messageId, "msg-1");
  const records = await store.getAssignedMessagesAfter("proc-1", 1, 0);
  assert.deepEqual(records.map((record) => record.messageId), ["msg-1", "msg-2"]);
});

test("store rejects conflicting assigned messages for same cursor", async () => {
  const store = await makeStore();
  await store.putAssignedMessage({
    version: 1,
    processId: "proc-1",
    messageId: "msg-1",
    assignmentId: "asg-1",
    epoch: 1,
    nonce: 1,
    messageDataItem: { value: 1 },
    assignmentDataItem: { nonce: 1 },
    status: "persisted"
  });

  await assert.rejects(
    store.putAssignedMessage({
      version: 1,
      processId: "proc-1",
      messageId: "msg-other",
      assignmentId: "asg-other",
      epoch: 1,
      nonce: 1,
      messageDataItem: { value: 2 },
      assignmentDataItem: { nonce: 1 },
      status: "persisted"
    }),
    /Assigned message conflict/
  );
});

test("store persists runtime state and latest snapshot for recovery", async () => {
  const store = await makeStore();
  const runtimeState = {
    version: 1,
    processId: "proc-1",
    moduleId: "mod-1",
    schedulerId: "sch-1",
    lastCommittedEpoch: 1,
    lastCommittedNonce: 2,
    latestCheckpointId: null,
    messageCountSinceCheckpoint: 2,
    updatedAt: "2026-03-27T00:00:00.000Z"
  };
  const snapshot = {
    version: 1,
    snapshotId: "snap-2",
    processId: "proc-1",
    epoch: 1,
    nonce: 2,
    stateEncoding: "json",
    stateBytes: "{\"count\":2}",
    stateHash: "hash-2",
    createdAt: "2026-03-27T00:00:00.000Z"
  };

  await store.putProcessRuntimeState(runtimeState);
  await store.putStateSnapshot(snapshot);

  const loadedRuntimeState = await store.getProcessRuntimeState("proc-1");
  const latestSnapshot = await store.getLatestStateSnapshot("proc-1");

  assert.deepEqual(loadedRuntimeState, runtimeState);
  assert.deepEqual(latestSnapshot, snapshot);
});

test("store returns pending outbox items only", async () => {
  const store = await makeStore();
  await store.putOutboxItems([
    {
      version: 1,
      outboxItemId: "out-1",
      sourceProcessId: "proc-1",
      sourceMessageId: "msg-1",
      targetProcessId: "proc-2",
      mode: "publish",
      status: "queued_publish"
    },
    {
      version: 1,
      outboxItemId: "out-2",
      sourceProcessId: "proc-1",
      sourceMessageId: "msg-1",
      targetProcessId: "proc-3",
      mode: "publish",
      status: "published"
    }
  ]);

  const pending = await store.getPendingOutboxItems("proc-1");
  assert.deepEqual(pending.map((item) => item.outboxItemId), ["out-1"]);
});

test("store persists and loads latest checkpoint", async () => {
  const store = await makeStore();
  const snapshot = {
    version: 1,
    snapshotId: "snap-100",
    processId: "proc-1",
    epoch: 1,
    nonce: 100,
    stateEncoding: "json",
    stateBytes: "{\"count\":100}",
    stateHash: "hash-100",
    createdAt: "2026-03-27T00:00:00.000Z"
  };
  const checkpoint = {
    version: 1,
    checkpointId: "chk-100",
    processId: "proc-1",
    epoch: 1,
    nonce: 100,
    snapshotId: snapshot.snapshotId,
    contentType: "application/octet-stream",
    contentEncoding: "json",
    stateHash: "hash-100",
    createdAt: "2026-03-27T00:00:00.000Z",
    status: "created"
  };

  await store.putStateSnapshot(snapshot);
  await store.putCheckpointRecord(checkpoint);

  const latestCheckpoint = await store.getLatestCheckpoint("proc-1");
  const loadedSnapshot = await store.getStateSnapshot("proc-1", "snap-100");

  assert.deepEqual(latestCheckpoint, checkpoint);
  assert.deepEqual(loadedSnapshot, snapshot);
});
