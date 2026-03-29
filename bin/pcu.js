#!/usr/bin/env node
import { readFile } from "node:fs/promises";
import path from "node:path";

import { createMockCuAdapter } from "../src/adapters/mock-cu.js";
import { createCuWasmAdapter } from "../src/adapters/cu-wasm.js";
import { createHttpPublisher } from "../src/adapters/http-publisher.js";
import { createArweaveBundlerAdapter } from "../src/adapters/arweave.js";
import {
  createHyperbeamGatewayAdapter,
  createHyperbeamMessagePusher,
  createHyperbeamSchedulerAdapter
} from "../src/adapters/hyperbeam.js";
import {
  createCheckpointPublishPayload,
  fetchCheckpointPayload,
  fetchTailAssignments,
  restoreCheckpointAndTail,
  restoreCheckpointPayload
} from "../src/ao/checkpoints.js";
import { assignedMessageFromAo, createAoAssignmentEnvelope, createAoMessageEnvelope } from "../src/ao/envelopes.js";
import { createSchedulerClient } from "../src/ao/scheduler.js";
import { processNextMessage, ingestAssignedMessage, processUntilIdle, replayFromCheckpoint } from "../src/core/harness.js";
import { FsProcessStore } from "../src/storage/fs-store.js";

/** Parse CLI argv into positional args and `--flag` values. */
function parseArgs(argv) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < argv.length; i += 1) {
    const value = argv[i];
    if (value.startsWith("--")) {
      const key = value.slice(2);
      const next = argv[i + 1];
      if (!next || next.startsWith("--")) {
        flags[key] = true;
      } else {
        flags[key] = next;
        i += 1;
      }
    } else {
      positional.push(value);
    }
  }
  return { positional, flags };
}

/** Require a CLI flag to be present. */
function requireFlag(flags, name) {
  if (!flags[name]) {
    throw new Error(`Missing required flag --${name}`);
  }
  return flags[name];
}

/** Parse a JSON-encoded CLI flag with an optional fallback. */
function parseJsonFlag(flags, name, fallback = null) {
  if (!flags[name]) return fallback;
  return JSON.parse(flags[name]);
}

/** Select the publish transport based on CLI flags. */
function createPublisher(flags) {
  if (flags["hb-push"]) {
    const hb = createHyperbeamMessagePusher({ baseUrl: flags["hb-push"] });
    return {
      async publish(item) {
        return hb.publish(item.targetProcessId, item);
      }
    };
  }
  if (flags["publish-url"]) {
    return createHttpPublisher({ url: flags["publish-url"] });
  }
  return null;
}

/** Select the compute adapter based on CLI flags. */
function createComputeAdapter(flags, store) {
  return flags.adapter === "cu"
    ? createCuWasmAdapter({ wasmPath: flags.wasm, moduleLoader: (moduleId) => store.getModuleSource(moduleId) })
    : createMockCuAdapter();
}

/** Initialize a process runtime record and its genesis snapshot. */
async function cmdInit(store, flags) {
  const processId = requireFlag(flags, "process");
  const moduleId = flags.module ?? "mock-module";
  const initialState = parseJsonFlag(flags, "state", { count: 0 });
  const moduleSource = flags["lua-file"]
    ? await readFile(path.resolve(flags["lua-file"]), "utf8")
    : (flags["lua-code"] ?? null);
  if (moduleSource) {
    await store.putModuleSource(moduleId, moduleSource);
  }
  await store.putProcessRuntimeState({
    version: 1,
    processId,
    moduleId,
    moduleSource: flags["embed-module"] ? moduleSource : null,
    schedulerId: flags.scheduler ?? "local",
    lastCommittedEpoch: 0,
    lastCommittedNonce: 0,
    latestCheckpointId: null,
    messageCountSinceCheckpoint: 0,
    updatedAt: new Date().toISOString()
  });
  await store.putStateSnapshot({
    version: 1,
    snapshotId: `snap-${processId}-0-0`,
    processId,
    epoch: 0,
    nonce: 0,
    stateEncoding: "json",
    stateBytes: JSON.stringify(initialState),
    stateHash: JSON.stringify(initialState),
    createdAt: new Date().toISOString()
  });
  console.log(JSON.stringify({ ok: true, command: "init", processId }));
}

/** Register a Lua module in the shared local module registry. */
async function cmdRegisterModule(store, flags) {
  const moduleId = requireFlag(flags, "module");
  const moduleSource = flags["lua-file"]
    ? await readFile(path.resolve(flags["lua-file"]), "utf8")
    : requireFlag(flags, "lua-code");
  const record = await store.putModuleSource(moduleId, moduleSource);
  console.log(JSON.stringify({ ok: true, command: "register-module", record: { moduleId: record.moduleId } }));
}

/** Ingest a local message or AO envelope pair into the process inbox. */
async function cmdIngest(store, flags) {
  if (flags["ao-message"] || flags["ao-assignment"]) {
    const message = JSON.parse(requireFlag(flags, "ao-message"));
    const assignment = JSON.parse(requireFlag(flags, "ao-assignment"));
    const record = await ingestAssignedMessage(store, assignedMessageFromAo({ message, assignment }));
    console.log(JSON.stringify({ ok: true, command: "ingest", record }));
    return;
  }

  const processId = requireFlag(flags, "process");
  const epoch = Number(requireFlag(flags, "epoch"));
  const nonce = Number(requireFlag(flags, "nonce"));
  const messageId = flags.message ?? `msg-${processId}-${epoch}-${nonce}`;
  const assignmentId = flags.assignment ?? `asg-${processId}-${epoch}-${nonce}`;
  const payload = parseJsonFlag(flags, "data", {});

  const messageEnvelope = createAoMessageEnvelope({ processId, messageId, assignmentId, data: payload });
  const assignmentEnvelope = createAoAssignmentEnvelope({ processId, assignmentId, messageId, epoch, nonce });

  const record = await ingestAssignedMessage(store, {
    processId,
    messageId,
    assignmentId,
    epoch,
    nonce,
    messageDataItem: payload,
    assignmentDataItem: assignmentEnvelope,
    aoMessage: messageEnvelope
  });

  console.log(JSON.stringify({ ok: true, command: "ingest", record }));
}

/** Process one pending message for a process. */
async function cmdStep(store, flags) {
  const processId = requireFlag(flags, "process");
  const hostedProcesses = new Set(String(flags.hosted ?? processId).split(",").filter(Boolean));
  const adapter = createComputeAdapter(flags, store);
  const publisher = createPublisher(flags);
  const result = await processNextMessage({
    processId,
    store,
    adapter,
    publisher,
    hostedProcesses
  });
  console.log(JSON.stringify({ ok: true, command: "step", result }));
}

/** Submit an AO message to a scheduler and ingest the returned assignment. */
async function cmdSubmit(store, flags) {
  const processId = requireFlag(flags, "process");
  const payload = parseJsonFlag(flags, "data", {});
  const epoch = Number(flags.epoch ?? 1);
  const nonce = Number(flags.nonce ?? 1);
  const messageId = flags.message ?? `msg-${processId}-${epoch}-${nonce}`;
  const assignmentId = flags.assignment ?? `asg-${processId}-${epoch}-${nonce}`;

  const message = createAoMessageEnvelope({
    processId,
    messageId,
    assignmentId,
    data: payload,
    tags: parseJsonFlag(flags, "tags", [])
  });

  const scheduler = createSchedulerClient({ url: requireFlag(flags, "scheduler-url") });
  const submission = await scheduler.submitMessage(message);
  const record = await ingestAssignedMessage(store, assignedMessageFromAo(submission));

  console.log(JSON.stringify({
    ok: true,
    command: "submit",
    submission,
    record
  }));
}

/** Replay pending messages, persisting by default or simulating with `--dry-run`. */
async function cmdReplay(store, flags) {
  const processId = requireFlag(flags, "process");
  const adapter = createComputeAdapter(flags, store);
  const result = flags["dry-run"]
    ? await replayFromCheckpoint({ processId, store, adapter })
    : await processUntilIdle({ processId, store, adapter });
  console.log(JSON.stringify({ ok: true, command: "replay", result }));
}

/** Publish the latest checkpoint through HTTP or an Arweave bundler. */
async function cmdPublishCheckpoint(store, flags) {
  const processId = requireFlag(flags, "process");
  const checkpoint = await store.getLatestCheckpoint(processId);
  if (!checkpoint) {
    throw new Error(`No checkpoint found for process ${processId}`);
  }
  const payload = await createCheckpointPublishPayload(store, checkpoint);
  let receipt;
  if (flags["arweave-bundler"]) {
    const bundler = createArweaveBundlerAdapter({ baseUrl: flags["arweave-bundler"] });
    receipt = await bundler.publishBundleBytes(Buffer.from(JSON.stringify(payload)), { codecDevice: "ans104@1.0" });
  } else {
    const publishUrl = requireFlag(flags, "publish-url");
    const response = await fetch(publishUrl, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload)
    });
    if (!response.ok) {
      throw new Error(`Checkpoint publish failed with status ${response.status}`);
    }
    receipt = await response.json();
  }
  console.log(JSON.stringify({ ok: true, command: "publish-checkpoint", checkpoint, payload, receipt }));
}

/** Restore a process from a remote checkpoint payload or HyperBEAM gateway. */
async function cmdRestoreCheckpoint(store, flags) {
  const payload = flags["hb-gateway"]
    ? await createHyperbeamGatewayAdapter({ baseUrl: flags["hb-gateway"] }).fetchCheckpoint(requireFlag(flags, "process"), { fresh: Boolean(flags.fresh) })
    : await fetchCheckpointPayload(requireFlag(flags, "source-url"));
  const restored = await restoreCheckpointPayload(store, payload);
  console.log(JSON.stringify({ ok: true, command: "restore-checkpoint", restored }));
}

/** Restore a checkpoint, ingest remote tail messages, and optionally replay them. */
async function cmdRestoreTail(store, flags) {
  const processId = requireFlag(flags, "process");
  const checkpointPayload = flags["hb-gateway"]
    ? await createHyperbeamGatewayAdapter({ baseUrl: flags["hb-gateway"] }).fetchCheckpoint(processId, { fresh: Boolean(flags.fresh) })
    : await fetchCheckpointPayload(requireFlag(flags, "checkpoint-url"));
  const tailRecords = flags["hb-scheduler"]
    ? await createHyperbeamSchedulerAdapter({ baseUrl: flags["hb-scheduler"] }).fetchTail(processId, {
      fromEpoch: Number(flags["from-epoch"] ?? 0),
      fromNonce: Number(flags["from-nonce"] ?? 0),
      limit: Number(flags.limit ?? 100)
    })
    : await fetchTailAssignments(requireFlag(flags, "tail-url"));
  const restored = await restoreCheckpointAndTail({
    store,
    checkpointPayload,
    tailRecords,
    ingestAssignedMessage
  });

  let replay = null;
  if (flags.replay) {
    const processId = restored.restored.checkpoint.processId;
    const adapter = createComputeAdapter(flags, store);
    replay = await processUntilIdle({ processId, store, adapter });
  }

  console.log(JSON.stringify({ ok: true, command: "restore-tail", restored, replay }));
}

/** Show current local process state, inbox, outbox, and checkpoint metadata. */
async function cmdStatus(store, flags) {
  const processId = requireFlag(flags, "process");
  const runtimeState = await store.getProcessRuntimeState(processId);
  const snapshot = await store.getLatestStateSnapshot(processId);
  const checkpoint = await store.getLatestCheckpoint(processId);
  const pendingOutbox = await store.getPendingOutboxItems(processId);
  const inboxTail = runtimeState
    ? await store.getAssignedMessagesAfter(processId, runtimeState.lastCommittedEpoch, runtimeState.lastCommittedNonce)
    : [];

  console.log(JSON.stringify({
    ok: true,
    command: "status",
    processId,
    runtimeState,
    snapshot,
    checkpoint,
    pendingOutbox,
    pendingInbox: inboxTail
  }));
}

/** Main entrypoint for the `pcu` CLI. */
async function main() {
  const { positional, flags } = parseArgs(process.argv.slice(2));
  const command = positional[0];
  const storeRoot = path.resolve(flags.store ?? ".pcu-store");
  const store = new FsProcessStore(storeRoot);

  if (!command) {
    throw new Error("Missing command. Use: init, register-module, ingest, submit, step, replay, publish-checkpoint, restore-checkpoint, restore-tail, status");
  }

  if (command === "init") return cmdInit(store, flags);
  if (command === "register-module") return cmdRegisterModule(store, flags);
  if (command === "ingest") return cmdIngest(store, flags);
  if (command === "submit") return cmdSubmit(store, flags);
  if (command === "step") return cmdStep(store, flags);
  if (command === "replay") return cmdReplay(store, flags);
  if (command === "publish-checkpoint") return cmdPublishCheckpoint(store, flags);
  if (command === "restore-checkpoint") return cmdRestoreCheckpoint(store, flags);
  if (command === "restore-tail") return cmdRestoreTail(store, flags);
  if (command === "status") return cmdStatus(store, flags);

  throw new Error(`Unknown command: ${command}`);
}

main().catch((error) => {
  console.error(JSON.stringify({ ok: false, error: error.message }));
  process.exitCode = 1;
});
