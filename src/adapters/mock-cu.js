function parseState(snapshot) {
  return JSON.parse(snapshot.stateBytes);
}

function stringifyState(state) {
  const stateBytes = JSON.stringify(state);
  return {
    stateEncoding: "json",
    stateBytes,
    stateHash: stateBytes
  };
}

export function createMockCuAdapter() {
  return {
    async createRuntime(meta) {
      return { meta, state: null, logs: [] };
    },

    async loadState(runtime, snapshot) {
      runtime.state = parseState(snapshot);
    },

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

    async exportState(runtime) {
      return stringifyState(runtime.state ?? {});
    },

    async disposeRuntime() {}
  };
}
