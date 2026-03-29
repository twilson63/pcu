import { assignedMessageFromAo, checkpointToAns104Payload } from "./envelopes.js";

/** Build a publishable checkpoint payload by pairing a checkpoint record with its stored snapshot. */
export async function createCheckpointPublishPayload(store, checkpoint) {
  if (!checkpoint) {
    throw new Error("checkpoint is required");
  }

  const snapshot = await store.getStateSnapshot(checkpoint.processId, checkpoint.snapshotId);
  if (!snapshot) {
    throw new Error(`missing snapshot for checkpoint ${checkpoint.checkpointId}`);
  }

  return checkpointToAns104Payload({ checkpoint, snapshot });
}

/** Restore local checkpoint and snapshot state from a bundle payload. */
export async function restoreCheckpointPayload(store, payload) {
  const item = payload?.bundle?.items?.[0];
  if (!item) {
    throw new Error("invalid checkpoint payload: missing bundle item");
  }

  const data = item.data;
  if (!data?.processId || data.epoch == null || data.nonce == null || data.state == null) {
    throw new Error("invalid checkpoint payload: missing checkpoint data");
  }

  const snapshot = {
    version: 1,
    snapshotId: data.snapshotId,
    processId: data.processId,
    epoch: data.epoch,
    nonce: data.nonce,
    stateEncoding: data.encoding ?? "json",
    stateBytes: data.state,
    stateHash: data.stateHash,
    createdAt: new Date().toISOString()
  };

  const checkpoint = {
    version: 1,
    checkpointId: data.checkpointId,
    processId: data.processId,
    epoch: data.epoch,
    nonce: data.nonce,
    snapshotId: data.snapshotId,
    contentType: item.tags?.find((tag) => tag.name === "Content-Type")?.value ?? "application/octet-stream",
    contentEncoding: data.encoding ?? "json",
    stateHash: data.stateHash,
    createdAt: new Date().toISOString(),
    status: "restored"
  };

  await store.putStateSnapshot(snapshot);
  await store.putCheckpointRecord(checkpoint);

  const currentRuntimeState = await store.getProcessRuntimeState(data.processId);
  await store.putProcessRuntimeState({
    version: 1,
    processId: data.processId,
    moduleId: currentRuntimeState?.moduleId ?? "mock-module",
    moduleSource: currentRuntimeState?.moduleSource ?? null,
    schedulerId: currentRuntimeState?.schedulerId ?? "restored",
    latestCheckpointId: checkpoint.checkpointId,
    lastCommittedEpoch: data.epoch,
    lastCommittedNonce: data.nonce,
    messageCountSinceCheckpoint: 0,
    updatedAt: new Date().toISOString()
  });

  return { checkpoint, snapshot };
}

/** Fetch a checkpoint payload from an HTTP endpoint. */
export async function fetchCheckpointPayload(url, fetchImpl = fetch) {
  const response = await fetchImpl(url);
  if (!response.ok) {
    throw new Error(`checkpoint fetch failed with status ${response.status}`);
  }
  return response.json();
}

/** Fetch and normalize remote assigned-message tail items from an HTTP endpoint. */
export async function fetchTailAssignments(url, fetchImpl = fetch) {
  const response = await fetchImpl(url);
  if (!response.ok) {
    throw new Error(`tail fetch failed with status ${response.status}`);
  }
  const payload = await response.json();
  const items = Array.isArray(payload?.items) ? payload.items : [];
  return items.map((item) => assignedMessageFromAo(item));
}

/** Restore a checkpoint first, then ingest only tail messages newer than its cursor. */
export async function restoreCheckpointAndTail({
  store,
  checkpointPayload,
  tailRecords = [],
  ingestAssignedMessage
}) {
  const restored = await restoreCheckpointPayload(store, checkpointPayload);
  for (const record of tailRecords) {
    if (
      record.processId === restored.checkpoint.processId &&
      (record.epoch > restored.checkpoint.epoch ||
        (record.epoch === restored.checkpoint.epoch && record.nonce > restored.checkpoint.nonce))
    ) {
      await ingestAssignedMessage(store, record);
    }
  }
  return {
    restored,
    ingestedTailCount: tailRecords.filter(
      (record) =>
        record.processId === restored.checkpoint.processId &&
        (record.epoch > restored.checkpoint.epoch ||
          (record.epoch === restored.checkpoint.epoch && record.nonce > restored.checkpoint.nonce))
    ).length
  };
}
