/** Normalize maybe-empty list values into arrays. */
function normalizeArray(value) {
  return Array.isArray(value) ? value : [];
}

/** Create a structured runner error payload. */
function makeError(code, message, details = {}) {
  return { code, message, details };
}

/** Compare ordered `(epoch, nonce)` cursors. */
function compareCursor(aEpoch, aNonce, bEpoch, bNonce) {
  if (aEpoch !== bEpoch) return aEpoch - bEpoch;
  return aNonce - bNonce;
}

/** Validate runner inputs before touching the compute adapter. */
function validateInputs(runtimeState, snapshot, assignedMessage, execOptions) {
  if (!runtimeState || !snapshot || !assignedMessage) {
    return makeError("INVALID_INPUT", "Runner requires runtimeState, snapshot, and assignedMessage.");
  }

  if (!assignedMessage.processId || !runtimeState.processId || !snapshot.processId) {
    return makeError("INVALID_INPUT", "Process identifiers are required on runtimeState, snapshot, and assignedMessage.");
  }

  if (assignedMessage.processId !== runtimeState.processId) {
    return makeError("PROCESS_MISMATCH", "Assigned message process does not match runtime state.", {
      assignedProcessId: assignedMessage.processId,
      runtimeProcessId: runtimeState.processId
    });
  }

  if (snapshot.processId !== runtimeState.processId) {
    return makeError("PROCESS_MISMATCH", "Snapshot process does not match runtime state.", {
      snapshotProcessId: snapshot.processId,
      runtimeProcessId: runtimeState.processId
    });
  }

  const snapshotEpoch = snapshot.nonce == null ? null : snapshot.epoch;
  const snapshotNonce = snapshot.nonce;
  const lastEpoch = runtimeState.lastCommittedEpoch ?? -1;
  const lastNonce = runtimeState.lastCommittedNonce ?? -1;
  if (snapshotEpoch !== null && snapshotNonce !== null && (snapshotEpoch !== lastEpoch || snapshotNonce !== lastNonce)) {
    return makeError("SNAPSHOT_CURSOR_MISMATCH", "Snapshot cursor does not match runtime state cursor.", {
      snapshotEpoch,
      snapshotNonce,
      lastCommittedEpoch: lastEpoch,
      lastCommittedNonce: lastNonce
    });
  }

  if (execOptions?.expectedProcessId && execOptions.expectedProcessId !== runtimeState.processId) {
    return makeError("PROCESS_MISMATCH", "Expected process does not match runtime state.", {
      expectedProcessId: execOptions.expectedProcessId,
      runtimeProcessId: runtimeState.processId
    });
  }

  if (
    typeof assignedMessage.epoch === "number" &&
    typeof assignedMessage.nonce === "number" &&
    compareCursor(assignedMessage.epoch, assignedMessage.nonce, lastEpoch, lastNonce) <= 0
  ) {
    return makeError("STALE_MESSAGE", "Assigned message is not newer than the committed cursor.", {
      assignedEpoch: assignedMessage.epoch,
      assignedNonce: assignedMessage.nonce,
      lastCommittedEpoch: lastEpoch,
      lastCommittedNonce: lastNonce
    });
  }

  return null;
}

/** Execute one assigned message deterministically against one committed snapshot. */
export async function runAssignedMessage({ runtimeState, snapshot, assignedMessage, adapter, execOptions = {} }) {
  if (!adapter) {
    return {
      status: "runtime_error",
      processId: runtimeState?.processId,
      messageId: assignedMessage?.messageId,
      epoch: assignedMessage?.epoch,
      nonce: assignedMessage?.nonce,
      logs: [],
      rawOutbox: [],
      rawToolCalls: [],
      error: makeError("MISSING_ADAPTER", "Runner requires a CU adapter.")
    };
  }

  const validationError = validateInputs(runtimeState, snapshot, assignedMessage, execOptions);
  if (validationError) {
    return {
      status: "runtime_error",
      processId: runtimeState?.processId,
      messageId: assignedMessage?.messageId,
      epoch: assignedMessage?.epoch,
      nonce: assignedMessage?.nonce,
      logs: [],
      rawOutbox: [],
      rawToolCalls: [],
      error: validationError
    };
  }

  let runtime;
  try {
    runtime = await adapter.createRuntime({
      processId: runtimeState.processId,
      moduleId: runtimeState.moduleId,
      runtimeConfig: runtimeState.runtimeConfig,
      processMeta: runtimeState
    });

    await adapter.loadState(runtime, snapshot);

    const evalResult = await adapter.applyAssignedMessage(runtime, assignedMessage, execOptions);
    const logs = normalizeArray(evalResult?.logs);

    if (evalResult?.status === "deterministic_error") {
      return {
        status: "deterministic_error",
        processId: runtimeState.processId,
        messageId: assignedMessage.messageId,
        epoch: assignedMessage.epoch,
        nonce: assignedMessage.nonce,
        logs,
        rawOutbox: [],
        rawToolCalls: [],
        error: evalResult.error ?? makeError("DETERMINISTIC_ERROR", "Deterministic execution failed.")
      };
    }

    if (evalResult?.status && evalResult.status !== "ok") {
      return {
        status: "runtime_error",
        processId: runtimeState.processId,
        messageId: assignedMessage.messageId,
        epoch: assignedMessage.epoch,
        nonce: assignedMessage.nonce,
        logs,
        rawOutbox: [],
        rawToolCalls: [],
        error: evalResult.error ?? makeError("RUNTIME_ERROR", "Execution failed inside the runtime.")
      };
    }

    const exportedState = await adapter.exportState(runtime);
    return {
      status: "ok",
      processId: runtimeState.processId,
      messageId: assignedMessage.messageId,
      epoch: assignedMessage.epoch,
      nonce: assignedMessage.nonce,
      exportedState,
      stateHash: exportedState?.stateHash,
      rawOutbox: normalizeArray(evalResult?.outbox),
      rawToolCalls: normalizeArray(evalResult?.toolCalls),
      logs,
      error: null
    };
  } catch (error) {
    return {
      status: "runtime_error",
      processId: runtimeState.processId,
      messageId: assignedMessage.messageId,
      epoch: assignedMessage.epoch,
      nonce: assignedMessage.nonce,
      logs: [],
      rawOutbox: [],
      rawToolCalls: [],
      error: makeError("RUNTIME_EXCEPTION", error instanceof Error ? error.message : String(error))
    };
  } finally {
    if (runtime && typeof adapter.disposeRuntime === "function") {
      await adapter.disposeRuntime(runtime);
    }
  }
}

export { compareCursor };
