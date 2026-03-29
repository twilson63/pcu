import { mkdir, readFile, readdir, rename, writeFile } from "node:fs/promises";
import path from "node:path";

/** Serialize a value as a single JSONL row. */
function asJsonLine(value) {
  return `${JSON.stringify(value)}\n`;
}

/** Ensure a directory exists before writing files into it. */
async function ensureDir(dirPath) {
  await mkdir(dirPath, { recursive: true });
}

/** Return whether a file exists without throwing on missing paths. */
async function fileExists(filePath) {
  try {
    await readFile(filePath, "utf8");
    return true;
  } catch {
    return false;
  }
}

/** Read and parse a JSON file. */
async function readJson(filePath) {
  const content = await readFile(filePath, "utf8");
  return JSON.parse(content);
}

/** Atomically write JSON using a temp file and rename. */
async function writeJsonAtomic(filePath, value) {
  const dirPath = path.dirname(filePath);
  await ensureDir(dirPath);
  const tempPath = `${filePath}.tmp-${process.pid}-${Date.now()}`;
  await writeFile(tempPath, JSON.stringify(value, null, 2));
  await rename(tempPath, filePath);
}

/** Sort records by `(epoch, nonce)` cursor order. */
function compareByCursor(a, b) {
  if (a.epoch !== b.epoch) return a.epoch - b.epoch;
  return a.nonce - b.nonce;
}

/** File-backed local store for process state, inbox, outbox, checkpoints, and modules. */
export class FsProcessStore {
  /** Create a store rooted at a local directory. */
  constructor(rootDir) {
    this.rootDir = rootDir;
  }

  /** Return the root directory for a process. */
  processDir(processId) {
    return path.join(this.rootDir, processId);
  }

  /** Return the assigned message directory for a process. */
  assignedMessagesDir(processId) {
    return path.join(this.processDir(processId), "assigned-messages");
  }

  /** Return the snapshot directory for a process. */
  snapshotsDir(processId) {
    return path.join(this.processDir(processId), "snapshots");
  }

  /** Return the outbox directory for a process. */
  outboxDir(processId) {
    return path.join(this.processDir(processId), "outbox");
  }

  /** Return the runtime state file path for a process. */
  runtimeStateFile(processId) {
    return path.join(this.processDir(processId), "runtime-state.json");
  }

  /** Return the latest snapshot pointer path for a process. */
  latestSnapshotFile(processId) {
    return path.join(this.processDir(processId), "latest-snapshot.json");
  }

  /** Return the checkpoint directory for a process. */
  checkpointsDir(processId) {
    return path.join(this.processDir(processId), "checkpoints");
  }

  /** Return the shared module registry directory. */
  modulesDir() {
    return path.join(this.rootDir, "modules");
  }

  /** Return the deterministic file path for an assigned message. */
  assignedMessageFile(record) {
    return path.join(this.assignedMessagesDir(record.processId), `${record.epoch}-${record.nonce}.json`);
  }

  /** Return the deterministic file path for an outbox item. */
  outboxItemFile(record) {
    return path.join(this.outboxDir(record.sourceProcessId), `${record.outboxItemId}.json`);
  }

  /** Return the deterministic file path for a state snapshot. */
  stateSnapshotFile(record) {
    return path.join(this.snapshotsDir(record.processId), `${record.snapshotId}.json`);
  }

  /** Insert an assigned message idempotently and reject conflicting duplicates. */
  async putAssignedMessage(record) {
    const filePath = this.assignedMessageFile(record);
    if (await fileExists(filePath)) {
      const existing = await readJson(filePath);
      if (
        existing.messageId !== record.messageId ||
        JSON.stringify(existing.messageDataItem ?? null) !== JSON.stringify(record.messageDataItem ?? null) ||
        JSON.stringify(existing.assignmentDataItem ?? null) !== JSON.stringify(record.assignmentDataItem ?? null)
      ) {
        throw new Error(`Assigned message conflict for ${record.processId} at ${record.epoch}:${record.nonce}`);
      }
      return existing;
    }
    await writeJsonAtomic(filePath, record);
    return record;
  }

  /** Read assigned messages newer than a cursor in ascending order. */
  async getAssignedMessagesAfter(processId, epoch, nonce) {
    const dirPath = this.assignedMessagesDir(processId);
    await ensureDir(dirPath);
    const files = await readdir(dirPath);
    const records = await Promise.all(files.map((file) => readJson(path.join(dirPath, file))));
    return records
      .filter((record) => record.epoch > epoch || (record.epoch === epoch && record.nonce > nonce))
      .sort(compareByCursor);
  }

  /** Update an assigned message record in place. */
  async updateAssignedMessage(record) {
    await writeJsonAtomic(this.assignedMessageFile(record), record);
    return record;
  }

  /** Persist the mutable runtime cursor and metadata for a process. */
  async putProcessRuntimeState(record) {
    await writeJsonAtomic(this.runtimeStateFile(record.processId), record);
    return record;
  }

  /** Read the mutable runtime state for a process. */
  async getProcessRuntimeState(processId) {
    const filePath = this.runtimeStateFile(processId);
    if (!(await fileExists(filePath))) return null;
    return readJson(filePath);
  }

  /** Persist a new immutable state snapshot and move the latest pointer. */
  async putStateSnapshot(record) {
    await writeJsonAtomic(this.stateSnapshotFile(record), record);
    await writeJsonAtomic(this.latestSnapshotFile(record.processId), {
      snapshotId: record.snapshotId,
      processId: record.processId,
      epoch: record.epoch,
      nonce: record.nonce
    });
    return record;
  }

  /** Resolve the latest committed state snapshot for a process. */
  async getLatestStateSnapshot(processId) {
    const latestPath = this.latestSnapshotFile(processId);
    if (!(await fileExists(latestPath))) return null;
    const latest = await readJson(latestPath);
    return readJson(path.join(this.snapshotsDir(processId), `${latest.snapshotId}.json`));
  }

  /** Read a specific snapshot by id. */
  async getStateSnapshot(processId, snapshotId) {
    const filePath = path.join(this.snapshotsDir(processId), `${snapshotId}.json`);
    if (!(await fileExists(filePath))) return null;
    return readJson(filePath);
  }

  /** Persist outbox items before dispatch or publish. */
  async putOutboxItems(items) {
    await Promise.all(items.map((item) => writeJsonAtomic(this.outboxItemFile(item), item)));
    return items;
  }

  /** Update one outbox item status. */
  async updateOutboxItem(item) {
    await writeJsonAtomic(this.outboxItemFile(item), item);
    return item;
  }

  /** Read outbox items that still need work. */
  async getPendingOutboxItems(processId) {
    const dirPath = this.outboxDir(processId);
    await ensureDir(dirPath);
    const files = await readdir(dirPath);
    const records = await Promise.all(files.map((file) => readJson(path.join(dirPath, file))));
    return records.filter((record) => record.status !== "published" && record.status !== "acked_local");
  }

  /** Return the deterministic checkpoint file path. */
  checkpointFile(record) {
    return path.join(this.checkpointsDir(record.processId), `${record.checkpointId}.json`);
  }

  /** Return the latest checkpoint pointer path for a process. */
  latestCheckpointFile(processId) {
    return path.join(this.processDir(processId), "latest-checkpoint.json");
  }

  /** Return the module registry path for a module id. */
  moduleFile(moduleId) {
    return path.join(this.modulesDir(), `${moduleId}.lua`);
  }

  /** Persist a checkpoint record and move the latest pointer. */
  async putCheckpointRecord(record) {
    await writeJsonAtomic(this.checkpointFile(record), record);
    await writeJsonAtomic(this.latestCheckpointFile(record.processId), {
      checkpointId: record.checkpointId,
      processId: record.processId,
      epoch: record.epoch,
      nonce: record.nonce,
      snapshotId: record.snapshotId
    });
    return record;
  }

  /** Read the latest checkpoint record for a process. */
  async getLatestCheckpoint(processId) {
    const latestPath = this.latestCheckpointFile(processId);
    if (!(await fileExists(latestPath))) return null;
    const latest = await readJson(latestPath);
    return readJson(path.join(this.checkpointsDir(processId), `${latest.checkpointId}.json`));
  }

  /** Persist Lua module source in the shared registry. */
  async putModuleSource(moduleId, source) {
    const filePath = this.moduleFile(moduleId);
    const dirPath = path.dirname(filePath);
    await ensureDir(dirPath);
    const tempPath = `${filePath}.tmp-${process.pid}-${Date.now()}`;
    await writeFile(tempPath, source, "utf8");
    await rename(tempPath, filePath);
    return { moduleId, source };
  }

  /** Read Lua module source from the shared registry. */
  async getModuleSource(moduleId) {
    const filePath = this.moduleFile(moduleId);
    if (!(await fileExists(filePath))) return null;
    return readFile(filePath, "utf8");
  }
}

export { asJsonLine };
