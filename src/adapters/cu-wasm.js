import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

/** Resolve the default vendored `cu.wasm` path. */
function defaultWasmPath() {
  return path.resolve(__dirname, "../../assets/cu.wasm");
}

/** Ensure a host-side external table exists for structured value exchange. */
function ensureExternalTable(runtime, tableId) {
  const id = Number(tableId);
  if (!runtime.externalTables.has(id)) {
    runtime.externalTables.set(id, new Map());
  }
  if (id >= runtime.nextTableId) {
    runtime.nextTableId = id + 1;
  }
  return runtime.externalTables.get(id);
}

/** Return a byte view over wasm linear memory. */
function getMemoryView(runtime) {
  return new Uint8Array(runtime.instance.exports.memory.buffer);
}

/** Read a UTF-8 string from wasm memory. */
function readUtf8(runtime, ptr, len) {
  const memory = getMemoryView(runtime);
  return Buffer.from(memory.slice(ptr, ptr + len)).toString("utf8");
}

/** Copy raw bytes into wasm memory. */
function writeBytes(runtime, ptr, bytes) {
  const memory = getMemoryView(runtime);
  memory.set(bytes, ptr);
}

/** Serialize a JS value into the compact table format understood by `cu.wasm`. */
function serializeObject(runtime, obj) {
  if (obj === null || obj === undefined) {
    return new Uint8Array([0x00]);
  }

  if (typeof obj === "boolean") {
    return new Uint8Array([0x01, obj ? 1 : 0]);
  }

  if (typeof obj === "number") {
    const isInteger = Number.isInteger(obj);
    const buffer = new ArrayBuffer(9);
    const view = new DataView(buffer);
    view.setUint8(0, isInteger ? 0x02 : 0x03);
    if (isInteger) {
      view.setBigInt64(1, BigInt(obj), true);
    } else {
      view.setFloat64(1, obj, true);
    }
    return new Uint8Array(buffer);
  }

  if (typeof obj === "string") {
    const strBytes = Buffer.from(obj, "utf8");
    const buffer = new ArrayBuffer(5 + strBytes.length);
    const view = new DataView(buffer);
    view.setUint8(0, 0x04);
    view.setUint32(1, strBytes.length, true);
    new Uint8Array(buffer).set(strBytes, 5);
    return new Uint8Array(buffer);
  }

  if (Array.isArray(obj)) {
    const tableId = runtime.nextTableId++;
    const table = ensureExternalTable(runtime, tableId);
    table.clear();
    obj.forEach((item, index) => {
      table.set(String(index + 1), serializeObject(runtime, item));
    });
    const buffer = new ArrayBuffer(5);
    const view = new DataView(buffer);
    view.setUint8(0, 0x07);
    view.setUint32(1, tableId, true);
    return new Uint8Array(buffer);
  }

  if (typeof obj === "object") {
    const tableId = runtime.nextTableId++;
    const table = ensureExternalTable(runtime, tableId);
    table.clear();
    for (const [key, value] of Object.entries(obj)) {
      table.set(key, serializeObject(runtime, value));
    }
    const buffer = new ArrayBuffer(5);
    const view = new DataView(buffer);
    view.setUint8(0, 0x07);
    view.setUint32(1, tableId, true);
    return new Uint8Array(buffer);
  }

  return new Uint8Array([0x00]);
}

/** Deserialize a compact external-table value back into JS. */
function deserializeObject(runtime, buffer) {
  if (!buffer || buffer.length === 0) return null;
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
  const type = view.getUint8(0);

  switch (type) {
    case 0x00:
      return null;
    case 0x01:
      return view.getUint8(1) !== 0;
    case 0x02:
      return Number(view.getBigInt64(1, true));
    case 0x03:
      return view.getFloat64(1, true);
    case 0x04: {
      const strLen = view.getUint32(1, true);
      return Buffer.from(buffer.slice(5, 5 + strLen)).toString("utf8");
    }
    case 0x07: {
      const tableId = view.getUint32(1, true);
      const table = runtime.externalTables.get(tableId);
      if (!table) return null;
      const keys = Array.from(table.keys());
      const isArray = keys.every((key, index) => key === String(index + 1));
      if (isArray) {
        return keys.map((key) => deserializeObject(runtime, table.get(key)));
      }
      const result = {};
      for (const [key, value] of table.entries()) {
        result[key] = deserializeObject(runtime, value);
      }
      return result;
    }
    default:
      return null;
  }
}

/** Resolve the `_io` exchange table id exposed by the runtime. */
function getIoTableId(runtime) {
  if (runtime.ioTableId == null) {
    const tableId = runtime.instance.exports.get_io_table_id?.() ?? 0;
    if (tableId === 0) {
      throw new Error("_io table not initialized");
    }
    runtime.ioTableId = tableId;
    ensureExternalTable(runtime, tableId);
  }
  return runtime.ioTableId;
}

/** Clear `_io` between runtime calls. */
function clearIo(runtime) {
  runtime.instance.exports.clear_io_table?.();
  if (runtime.ioTableId != null) {
    const table = ensureExternalTable(runtime, runtime.ioTableId);
    table.delete("input");
    table.delete("output");
    table.delete("meta");
  }
}

/** Set the next `_io.input` payload. */
function setInput(runtime, value) {
  const tableId = getIoTableId(runtime);
  const table = ensureExternalTable(runtime, tableId);
  table.set("input", serializeObject(runtime, value));
}

/** Read `_io.output` back from the runtime. */
function getOutput(runtime) {
  const tableId = getIoTableId(runtime);
  const table = runtime.externalTables.get(tableId);
  if (!table) return null;
  const value = table.get("output");
  if (!value) return null;
  return deserializeObject(runtime, value);
}

/** Resolve the shared wasm code buffer pointer. */
function getBufferPtr(runtime) {
  return runtime.instance.exports.get_buffer_ptr();
}

/** Resolve the shared wasm code buffer size. */
function getBufferSize(runtime) {
  return runtime.instance.exports.get_buffer_size();
}

/** Decode a negative `compute` result into a readable error string. */
function decodeComputeError(runtime, resultLen) {
  const bufferPtr = getBufferPtr(runtime);
  const memory = getMemoryView(runtime);
  const errorLen = Math.max(0, -resultLen - 1);
  return Buffer.from(memory.slice(bufferPtr, bufferPtr + errorLen)).toString("utf8");
}

/** Execute a Lua source string through the wasm compute entrypoint. */
function executeLua(runtime, code) {
  const codeBytes = Buffer.from(code, "utf8");
  const bufferPtr = getBufferPtr(runtime);
  const bufferSize = getBufferSize(runtime);
  if (codeBytes.length > bufferSize) {
    throw new Error(`Lua code too large (${codeBytes.length} > ${bufferSize})`);
  }
  writeBytes(runtime, bufferPtr, codeBytes);
  return runtime.instance.exports.compute(bufferPtr, codeBytes.length);
}

/** Built-in fallback module used when no module is registered for a process. */
function defaultModuleSource() {
  return [
    "function handle(msg, state, env)",
    "  state = state or {}",
    "  if msg.op == 'fail' then error('mock failure requested') end",
    "  if msg.op == 'inc' then state.count = (state.count or 0) + (msg.value or 1) end",
    "  if msg.op == 'set' then state.value = msg.value end",
    "  return { state = state, outbox = msg.emit or {}, toolCalls = msg.tools or {}, logs = { 'op:' .. tostring(msg.op or 'noop'), 'process:' .. tostring(env.process.id) } }",
    "end"
  ].join("\n");
}

/** Wrap a process module in the glue expected by the harness runtime. */
function handlerScript(moduleSource) {
  return [
    moduleSource,
    "local msg = _io.input.message or {}",
    "local env = _io.input.env or {}",
    "_home.state = _home.state or {}",
    "local result = handle(msg, _home.state, env) or {}",
    "_home.state = result.state or _home.state or {}",
    "_io.output = { state = _home.state, outbox = result.outbox or {}, toolCalls = result.toolCalls or {}, logs = result.logs or {} }"
  ].join("\n");
}

/** Build the stable `env` object passed to `handle(msg, state, env)`. */
function buildExecutionEnv(runtime, assignedMessage) {
  return {
    process: {
      id: runtime.meta.processId,
      moduleId: runtime.meta.moduleId,
      schedulerId: runtime.meta.processMeta?.schedulerId ?? null,
      owner: runtime.meta.processMeta?.owner ?? null
    },
    message: {
      id: assignedMessage.messageId,
      assignmentId: assignedMessage.assignmentId,
      epoch: assignedMessage.epoch,
      nonce: assignedMessage.nonce
    },
    runtime: {
      wasmPath: runtime.wasmPath
    }
  };
}

/** Provide the host imports required by `cu.wasm`. */
function createImports(runtime) {
  return {
    env: {
      js_time_now: () => 0,
      js_ext_table_set: (tableId, keyPtr, keyLen, valPtr, valLen) => {
        try {
          const table = ensureExternalTable(runtime, tableId);
          const key = readUtf8(runtime, keyPtr, keyLen);
          const memory = getMemoryView(runtime);
          table.set(key, new Uint8Array(memory.slice(valPtr, valPtr + valLen)));
          return 0;
        } catch {
          return -1;
        }
      },
      js_ext_table_get: (tableId, keyPtr, keyLen, valPtr, maxLen) => {
        try {
          const table = runtime.externalTables.get(Number(tableId));
          if (!table) return -1;
          const key = readUtf8(runtime, keyPtr, keyLen);
          const value = table.get(key);
          if (value === undefined || value.length > maxLen) return -1;
          writeBytes(runtime, valPtr, value);
          return value.length;
        } catch {
          return -1;
        }
      },
      js_ext_table_delete: (tableId, keyPtr, keyLen) => {
        try {
          const table = runtime.externalTables.get(Number(tableId));
          if (!table) return -1;
          const key = readUtf8(runtime, keyPtr, keyLen);
          table.delete(key);
          return 0;
        } catch {
          return -1;
        }
      },
      js_ext_table_size: (tableId) => {
        const table = runtime.externalTables.get(Number(tableId));
        return table ? table.size : 0;
      },
      js_ext_table_keys: (tableId, bufPtr, maxLen) => {
        try {
          const table = runtime.externalTables.get(Number(tableId));
          if (!table) return -1;
          const bytes = Buffer.from(Array.from(table.keys()).join("\n"), "utf8");
          if (bytes.length > maxLen) return -1;
          writeBytes(runtime, bufPtr, bytes);
          return bytes.length;
        } catch {
          return -1;
        }
      }
    }
  };
}

/** Create the real wasm-backed CU adapter used by the PCU harness. */
export function createCuWasmAdapter({ wasmPath = defaultWasmPath(), moduleLoader = null } = {}) {
  return {
    /** Instantiate `cu.wasm`, host imports, and the selected process module. */
    async createRuntime(meta) {
      const loadedModuleSource = meta.processMeta?.moduleSource
        ?? meta.moduleSource
        ?? (moduleLoader && meta.moduleId ? await moduleLoader(meta.moduleId) : null);
      const runtime = {
        meta,
        wasmPath,
        moduleSource: loadedModuleSource ?? defaultModuleSource(),
        externalTables: new Map(),
        nextTableId: 1,
        ioTableId: null,
        homeTableId: null,
        lastOutput: null,
        state: {}
      };

      const wasmBuffer = await readFile(wasmPath);
      const { instance } = await WebAssembly.instantiate(wasmBuffer, createImports(runtime));
      runtime.instance = instance;
      const initResult = runtime.instance.exports.init?.() ?? 0;
      if (initResult !== 0) {
        throw new Error(`cu init failed: ${initResult}`);
      }

      const homeTableId = runtime.instance.exports.get_memory_table_id?.() ?? 0;
      if (homeTableId > 0) {
        runtime.homeTableId = homeTableId;
        ensureExternalTable(runtime, homeTableId);
      }
      if (runtime.instance.exports.sync_external_table_counter) {
        runtime.instance.exports.sync_external_table_counter(runtime.nextTableId);
      }
      getIoTableId(runtime);

      return runtime;
    },

    /** Load a host snapshot into `_home.state` before execution. */
    async loadState(runtime, snapshot) {
      runtime.state = snapshot?.stateBytes ? JSON.parse(snapshot.stateBytes) : {};
      clearIo(runtime);
      setInput(runtime, { state: runtime.state });
      const result = executeLua(runtime, "_home.state = _io.input.state or {}; _io.output = { ok = true }");
      if (result < 0) {
        throw new Error(decodeComputeError(runtime, result));
      }
      clearIo(runtime);
    },

    /** Execute one assigned message against the current module + state. */
    async applyAssignedMessage(runtime, assignedMessage) {
      try {
        clearIo(runtime);
        setInput(runtime, {
          message: assignedMessage.messageDataItem ?? {},
          env: buildExecutionEnv(runtime, assignedMessage)
        });
        const result = executeLua(runtime, handlerScript(runtime.moduleSource));

        if (result < 0) {
          return {
            status: "deterministic_error",
            logs: [],
            error: {
              code: "PROCESS_ERROR",
              message: decodeComputeError(runtime, result)
            }
          };
        }

        runtime.lastOutput = getOutput(runtime) ?? {};
        runtime.state = runtime.lastOutput.state ?? runtime.state;
        return {
          status: "ok",
          outbox: Array.isArray(runtime.lastOutput.outbox) ? runtime.lastOutput.outbox : [],
          toolCalls: Array.isArray(runtime.lastOutput.toolCalls) ? runtime.lastOutput.toolCalls : [],
          logs: Array.isArray(runtime.lastOutput.logs) ? runtime.lastOutput.logs : []
        };
      } catch (error) {
        return {
          status: "deterministic_error",
          logs: [],
          error: {
            code: "PROCESS_ERROR",
            message: error instanceof Error ? error.message : String(error)
          }
        };
      }
    },

    /** Export `_home.state` in the harness snapshot shape. */
    async exportState(runtime) {
      clearIo(runtime);
      const result = executeLua(runtime, "_io.output = _home.state or {}");
      if (result < 0) {
        throw new Error(decodeComputeError(runtime, result));
      }
      const output = getOutput(runtime) ?? {};
      runtime.state = output;
      const stateBytes = JSON.stringify(output);
      clearIo(runtime);
      return {
        stateEncoding: "json",
        stateBytes,
        stateHash: stateBytes
      };
    },

    /** Dispose runtime resources; currently a no-op for per-call instances. */
    async disposeRuntime() {}
  };
}
