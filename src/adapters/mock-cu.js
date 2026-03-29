/** Decode a stored snapshot into plain JS state for the mock adapter. */
function parseState(snapshot) {
  return JSON.parse(snapshot.stateBytes);
}

/** Encode mock runtime state back into the harness snapshot shape. */
function stringifyState(state) {
  const stateBytes = JSON.stringify(state);
  return {
    stateEncoding: "json",
    stateBytes,
    stateHash: stateBytes
  };
}

/** Create a tiny in-process adapter used by tests and non-wasm prototype flows. */
export function createMockCuAdapter() {
  return {
    /** Allocate a mock runtime container. */
    async createRuntime(meta) {
      return { meta, state: null, logs: [] };
    },

    /** Load prior state into the mock runtime. */
    async loadState(runtime, snapshot) {
      runtime.state = parseState(snapshot);
    },

    /** Apply one message using built-in mock operations. */
    async applyAssignedMessage(runtime, assignedMessage) {
      const input = assignedMessage.messageDataItem ?? {};
      const op = input.op ?? "noop";

      if (op === "fail") {
        return {
          status: "deterministic_error",
          logs: ["fail"],
          error: { code: "PROCESS_ERROR", message: "mock failure requested" }
        };
      }

      if (op === "inc") {
        runtime.state.count = (runtime.state.count ?? 0) + (input.value ?? 1);
      } else if (op === "set") {
        runtime.state.value = input.value;
      }

      const outbox = Array.isArray(input.emit) ? input.emit : [];
      return {
        status: "ok",
        outbox,
        toolCalls: Array.isArray(input.tools) ? input.tools : [],
        logs: [`op:${op}`]
      };
    },

    /** Export current mock state in snapshot form. */
    async exportState(runtime) {
      return stringifyState(runtime.state ?? {});
    },

    /** Dispose runtime resources; no-op for the mock adapter. */
    async disposeRuntime() {}
  };
}
