import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { createCheckpointPublishPayload, restoreCheckpointAndTail, restoreCheckpointPayload } from "../src/ao/checkpoints.js";
import { FsProcessStore } from "../src/storage/fs-store.js";
import { ingestAssignedMessage } from "../src/core/harness.js";

test("checkpoint publish payload is built from stored snapshot", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "pcu-chk-"));
  const store = new FsProcessStore(root);

  await store.putStateSnapshot({
    version: 1,
    snapshotId: "snap-proc-1-1-100",
    processId: "proc-1",
    epoch: 1,
    nonce: 100,
    stateEncoding: "json",
    stateBytes: '{"count":100}',
    stateHash: "hash-100",
    createdAt: "2026-03-28T00:00:00.000Z"
  });

  const payload = await createCheckpointPublishPayload(store, {
    checkpointId: "chk-proc-1-1-100",
    processId: "proc-1",
    snapshotId: "snap-proc-1-1-100",
    epoch: 1,
    nonce: 100,
    stateHash: "hash-100",
    contentType: "application/octet-stream",
    contentEncoding: "json"
  });

  assert.equal(payload.type, "ans104-bundle");
  assert.equal(payload.bundle.items[0].data.state, '{"count":100}');
});

test("checkpoint payload can restore local snapshot and runtime state", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "pcu-chk-"));
  const store = new FsProcessStore(root);

  const payload = {
    type: "ans104-bundle",
    bundle: {
      version: "1.0.0",
      items: [
        {
          id: "chk-proc-9-2-50",
          tags: [{ name: "Content-Type", value: "application/octet-stream" }],
          data: {
            processId: "proc-9",
            checkpointId: "chk-proc-9-2-50",
            snapshotId: "snap-proc-9-2-50",
            epoch: 2,
            nonce: 50,
            stateHash: "hash-50",
            encoding: "json",
            state: '{"value":50}'
          }
        }
      ]
    }
  };

  const restored = await restoreCheckpointPayload(store, payload);
  const runtimeState = await store.getProcessRuntimeState("proc-9");
  const snapshot = await store.getLatestStateSnapshot("proc-9");

  assert.equal(restored.checkpoint.checkpointId, "chk-proc-9-2-50");
  assert.equal(runtimeState.lastCommittedNonce, 50);
  assert.equal(snapshot.stateBytes, '{"value":50}');
});

test("checkpoint restore can ingest remote tail messages after checkpoint cursor", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "pcu-chk-"));
  const store = new FsProcessStore(root);

  const checkpointPayload = {
    type: "ans104-bundle",
    bundle: {
      version: "1.0.0",
      items: [
        {
          id: "chk-proc-1-2-10",
          tags: [{ name: "Content-Type", value: "application/octet-stream" }],
          data: {
            processId: "proc-1",
            checkpointId: "chk-proc-1-2-10",
            snapshotId: "snap-proc-1-2-10",
            epoch: 2,
            nonce: 10,
            stateHash: "hash-210",
            encoding: "json",
            state: '{"count":10}'
          }
        }
      ]
    }
  };

  const tailRecords = [
    {
      version: 1,
      processId: "proc-1",
      messageId: "msg-11",
      assignmentId: "asg-11",
      epoch: 2,
      nonce: 11,
      messageDataItem: { op: "inc" },
      assignmentDataItem: { source: "tail" }
    },
    {
      version: 1,
      processId: "proc-1",
      messageId: "msg-9",
      assignmentId: "asg-9",
      epoch: 2,
      nonce: 9,
      messageDataItem: { op: "old" },
      assignmentDataItem: { source: "tail" }
    }
  ];

  const restored = await restoreCheckpointAndTail({
    store,
    checkpointPayload,
    tailRecords,
    ingestAssignedMessage
  });

  const pending = await store.getAssignedMessagesAfter("proc-1", 2, 10);
  assert.equal(restored.ingestedTailCount, 1);
  assert.equal(pending.length, 1);
  assert.equal(pending[0].messageId, "msg-11");
});
