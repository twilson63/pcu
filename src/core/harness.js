import { runAssignedMessage } from "./runner.js";

/** Default outbox routing: local when hosted, otherwise publish unless cast/tool. */
function defaultClassifyOutboxItem(item, hostedProcesses = new Set()) {
  if (item?.type === "tool") return "tool";
  if (item?.cast === true) return "cast";
  if (item?.targetProcessId && hostedProcesses.has(item.targetProcessId)) return "local";
  return "publish";
}

/** Build stable ids for persisted harness artifacts. */
function stableId(parts) {
  return parts.map((part) => String(part).replace(/[^a-zA-Z0-9_-]/g, "_")).join("-");
}

/** Build the canonical snapshot id for a `(process, epoch, nonce)` cursor. */
function snapshotIdFor(processId, epoch, nonce) {
  return stableId(["snap", processId, epoch, nonce]);
}

/** Create a persisted snapshot record from exported runtime state. */
function makeSnapshotRecord(processId, epoch, nonce, exportedState) {
  return {
    version: 1,
    snapshotId: snapshotIdFor(processId, epoch, nonce),
    processId,
    epoch,
    nonce,
    stateEncoding: exportedState.stateEncoding,
    stateBytes: exportedState.stateBytes,
    stateHash: exportedState.stateHash,
    createdAt: new Date().toISOString()
  };
}

/** Create a persisted checkpoint record from a committed snapshot. */
function makeCheckpointRecord(processId, snapshot, messageCountSinceCheckpoint) {
  return {
    version: 1,
    checkpointId: stableId(["chk", processId, snapshot.epoch, snapshot.nonce]),
    processId,
    epoch: snapshot.epoch,
    nonce: snapshot.nonce,
    snapshotId: snapshot.snapshotId,
    contentType: "application/octet-stream",
    contentEncoding: snapshot.stateEncoding,
    stateHash: snapshot.stateHash,
    createdAt: new Date().toISOString(),
    status: "created",
    messageCountSinceCheckpoint
  };
}

/** Convert raw runtime outbox items into persisted harness outbox records. */
function makeOutboxItems(processId, sourceMessageId, rawOutbox, hostedProcesses, classifyOutboxItem) {
  return rawOutbox.map((item, index) => {
    const mode = classifyOutboxItem(item, hostedProcesses);
    const localAssignment = mode === "local"
      ? {
          epoch: item.localEpoch ?? item.sourceEpoch ?? 1,
          nonce: item.localNonce ?? item.sourceNonce ?? (index + 1)
        }
      : null;
    return {
      version: 1,
      outboxItemId: stableId(["out", processId, sourceMessageId, index]),
      sourceProcessId: processId,
      sourceMessageId,
      targetProcessId: item.targetProcessId ?? null,
      mode,
      localAssignment,
      dataItem: item,
      status: mode === "local" ? "queued_local" : mode === "tool" ? "created" : "queued_publish",
      createdAt: new Date().toISOString(),
      lastAttemptAt: null,
      attemptCount: 0
    };
  });
}

/** Normalize and persist one assigned message. */
export async function ingestAssignedMessage(store, record) {
  const normalized = {
    ...record,
    version: record.version ?? 1,
    status: record.status ?? "persisted",
    receivedAt: record.receivedAt ?? new Date().toISOString()
  };
  return store.putAssignedMessage(normalized);
}

/** Enqueue locally targeted outbox items back into hosted process inboxes. */
export async function drainLocalOutbox(processId, store) {
  const pending = await store.getPendingOutboxItems(processId);
  const localItems = pending.filter((item) => item.mode === "local");
  for (const item of localItems) {
    const targetMessage = {
      version: 1,
      processId: item.targetProcessId,
      messageId: item.dataItem.messageId ?? item.outboxItemId,
      assignmentId: item.dataItem.assignmentId ?? `local-${item.outboxItemId}`,
      epoch: item.localAssignment.epoch,
      nonce: item.localAssignment.nonce,
      messageDataItem: item.dataItem,
      assignmentDataItem: { local: true, sourceMessageId: item.sourceMessageId },
      status: "persisted",
      receivedAt: new Date().toISOString()
    };
    await ingestAssignedMessage(store, targetMessage);
    await store.updateOutboxItem({
      ...item,
      status: "acked_local",
      lastAttemptAt: new Date().toISOString(),
      attemptCount: (item.attemptCount ?? 0) + 1
    });
  }
}

/** Try delivering publish/cast outbox items with the configured publisher. */
export async function drainPublishOutbox(processId, store, publisher) {
  if (!publisher || typeof publisher.publish !== "function") {
    return { attempted: 0, published: 0, failed: 0, skipped: true };
  }

  const pending = await store.getPendingOutboxItems(processId);
  const publishItems = pending.filter((item) => item.mode === "publish" || item.mode === "cast");
  let published = 0;
  let failed = 0;

  for (const item of publishItems) {
    try {
      const receipt = await publisher.publish(item);
      await store.updateOutboxItem({
        ...item,
        status: "published",
        publishReceipt: receipt ?? null,
        lastAttemptAt: new Date().toISOString(),
        attemptCount: (item.attemptCount ?? 0) + 1
      });
      published += 1;
    } catch (error) {
      await store.updateOutboxItem({
        ...item,
        status: "failed",
        publishError: error instanceof Error ? error.message : String(error),
        lastAttemptAt: new Date().toISOString(),
        attemptCount: (item.attemptCount ?? 0) + 1
      });
      failed += 1;
    }
  }

  return {
    attempted: publishItems.length,
    published,
    failed,
    skipped: false
  };
}

/** Process the next available assigned message and persist the resulting state transition. */
export async function processNextMessage({
  processId,
  store,
  adapter,
  publisher = null,
  hostedProcesses = new Set([processId]),
  classifyOutboxItem = defaultClassifyOutboxItem,
  execOptions = {}
}) {
  await drainLocalOutbox(processId, store);
  const publishBefore = await drainPublishOutbox(processId, store, publisher);

  const runtimeState = await store.getProcessRuntimeState(processId);
  if (!runtimeState) {
    return { status: "idle", reason: "missing_runtime_state" };
  }

  let snapshot = await store.getLatestStateSnapshot(processId);
  if (
    snapshot &&
    (snapshot.epoch !== runtimeState.lastCommittedEpoch || snapshot.nonce !== runtimeState.lastCommittedNonce)
  ) {
    snapshot = await store.getStateSnapshot(
      processId,
      snapshotIdFor(processId, runtimeState.lastCommittedEpoch, runtimeState.lastCommittedNonce)
    );
  }
  if (!snapshot) {
    return { status: "idle", reason: "missing_snapshot" };
  }

  const pending = await store.getAssignedMessagesAfter(
    processId,
    runtimeState.lastCommittedEpoch ?? -1,
    runtimeState.lastCommittedNonce ?? -1
  );
  const assignedMessage = pending[0];
  if (!assignedMessage) {
    return { status: "idle", reason: "empty_inbox" };
  }

  await store.updateAssignedMessage({ ...assignedMessage, status: "evaluating" });

  const result = await runAssignedMessage({
    runtimeState,
    snapshot,
    assignedMessage,
    adapter,
    execOptions
  });

  if (result.status !== "ok") {
    await store.updateAssignedMessage({ ...assignedMessage, status: "failed", error: result.error });
    return { status: result.status, assignedMessage, result };
  }

  const nextSnapshot = makeSnapshotRecord(processId, assignedMessage.epoch, assignedMessage.nonce, result.exportedState);
  const outboxItems = makeOutboxItems(
    processId,
    assignedMessage.messageId,
    result.rawOutbox.map((item) => ({
      ...item,
      sourceEpoch: assignedMessage.epoch,
      sourceNonce: assignedMessage.nonce * 1000
    })),
    hostedProcesses,
    classifyOutboxItem
  );

  await store.putStateSnapshot(nextSnapshot);
  await store.putOutboxItems(outboxItems);

  const nextRuntimeState = {
    ...runtimeState,
    lastCommittedEpoch: assignedMessage.epoch,
    lastCommittedNonce: assignedMessage.nonce,
    messageCountSinceCheckpoint: (runtimeState.messageCountSinceCheckpoint ?? 0) + 1,
    updatedAt: new Date().toISOString()
  };

  await store.putProcessRuntimeState(nextRuntimeState);

  let checkpoint = null;
  if (nextRuntimeState.messageCountSinceCheckpoint % 100 === 0) {
    checkpoint = makeCheckpointRecord(processId, nextSnapshot, nextRuntimeState.messageCountSinceCheckpoint);
    await store.putCheckpointRecord(checkpoint);
    nextRuntimeState.latestCheckpointId = checkpoint.checkpointId;
    nextRuntimeState.messageCountSinceCheckpoint = 0;
    await store.putProcessRuntimeState(nextRuntimeState);
  }

  await store.updateAssignedMessage({ ...assignedMessage, status: "committed" });
  await drainLocalOutbox(processId, store);
  const publishAfter = await drainPublishOutbox(processId, store, publisher);

  return {
    status: "committed",
    assignedMessage,
    snapshot: nextSnapshot,
    runtimeState: nextRuntimeState,
    outboxItems,
    checkpoint,
    publishBefore,
    publishAfter
  };
}

/** Replay messages after the latest checkpoint without mutating committed local state. */
export async function replayFromCheckpoint({ processId, store, adapter, execOptions = {} }) {
  const runtimeState = await store.getProcessRuntimeState(processId);
  if (!runtimeState) {
    return { status: "idle", reason: "missing_runtime_state" };
  }

  const checkpoint = await store.getLatestCheckpoint(processId);
  let baseSnapshot;
  let replayState;

  if (checkpoint) {
    baseSnapshot = await store.getStateSnapshot(processId, checkpoint.snapshotId);
    replayState = {
      ...runtimeState,
      lastCommittedEpoch: checkpoint.epoch,
      lastCommittedNonce: checkpoint.nonce
    };
  } else {
    baseSnapshot = await store.getLatestStateSnapshot(processId);
    replayState = { ...runtimeState };
  }

  if (!baseSnapshot) {
    return { status: "idle", reason: "missing_snapshot" };
  }

  const tail = await store.getAssignedMessagesAfter(
    processId,
    replayState.lastCommittedEpoch ?? -1,
    replayState.lastCommittedNonce ?? -1
  );

  let currentSnapshot = baseSnapshot;
  for (const assignedMessage of tail) {
    const result = await runAssignedMessage({
      runtimeState: replayState,
      snapshot: currentSnapshot,
      assignedMessage,
      adapter,
      execOptions
    });
    if (result.status !== "ok") {
      return { status: result.status, checkpoint, failedMessage: assignedMessage, result };
    }

    currentSnapshot = {
      version: 1,
      snapshotId: `replay-${assignedMessage.messageId}`,
      processId,
      epoch: assignedMessage.epoch,
      nonce: assignedMessage.nonce,
      stateEncoding: result.exportedState.stateEncoding,
      stateBytes: result.exportedState.stateBytes,
      stateHash: result.exportedState.stateHash,
      createdAt: new Date().toISOString()
    };
    replayState = {
      ...replayState,
      lastCommittedEpoch: assignedMessage.epoch,
      lastCommittedNonce: assignedMessage.nonce
    };
  }

  return {
    status: "ok",
    checkpoint,
    replayedCount: tail.length,
    snapshot: currentSnapshot,
    runtimeState: replayState
  };
}

/** Keep processing messages until the process inbox is empty or a failure occurs. */
export async function processUntilIdle({
  processId,
  store,
  adapter,
  publisher = null,
  hostedProcesses = new Set([processId]),
  classifyOutboxItem = defaultClassifyOutboxItem,
  execOptions = {}
}) {
  const results = [];

  while (true) {
    const result = await processNextMessage({
      processId,
      store,
      adapter,
      publisher,
      hostedProcesses,
      classifyOutboxItem,
      execOptions
    });

    if (result.status === "idle") {
      return {
        status: "ok",
        processedCount: results.length,
        final: result,
        results
      };
    }

    results.push(result);

    if (result.status !== "committed") {
      return {
        status: result.status,
        processedCount: results.length,
        final: result,
        results
      };
    }
  }
}

export { defaultClassifyOutboxItem };
