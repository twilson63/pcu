import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

function runCli(args, cwd = "/Users/tron/junk/ideas/pcu") {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["./bin/pcu.js", ...args], { cwd });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => {
      stdout += chunk.toString();
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    child.on("close", (code) => {
      if (code !== 0) {
        reject(new Error(stderr || stdout || `cli exited with ${code}`));
        return;
      }
      resolve(JSON.parse(stdout.trim()));
    });
  });
}

test("cli can init, ingest, step, and inspect process state", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));

  const init = await runCli(["init", "--store", storeDir, "--process", "proc-1", "--state", '{"count":0}']);
  assert.equal(init.ok, true);

  const ingest = await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"op":"inc","value":2}'
  ]);
  assert.equal(ingest.ok, true);

  const step = await runCli(["step", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(step.result.status, "committed");

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(status.runtimeState.lastCommittedNonce, 1);
  assert.equal(JSON.parse(status.snapshot.stateBytes).count, 2);
});

test("cli replay returns current state when checkpoint exists or tail is empty", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));

  await runCli(["init", "--store", storeDir, "--process", "proc-1"]);
  const replay = await runCli(["replay", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(replay.result.status, "ok");
  assert.equal(replay.result.processedCount, 0);
});

test("cli replay persists committed state by default", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));

  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--state", '{"count":0}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"op":"inc","value":5}'
  ]);

  const replay = await runCli(["replay", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(replay.result.status, "ok");
  assert.equal(replay.result.processedCount, 1);

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(status.runtimeState.lastCommittedNonce, 1);
  assert.equal(status.pendingInbox.length, 0);
  assert.equal(JSON.parse(status.snapshot.stateBytes).count, 5);
});

test("cli replay supports dry-run behavior", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));

  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--state", '{"count":0}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"op":"inc","value":5}'
  ]);

  const replay = await runCli(["replay", "--store", storeDir, "--process", "proc-1", "--dry-run"]);
  assert.equal(replay.result.status, "ok");
  assert.equal(replay.result.replayedCount, 1);

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(status.runtimeState.lastCommittedNonce, 0);
  assert.equal(status.pendingInbox.length, 1);
});

test("cli can step with real cu.wasm adapter", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));

  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--state", '{"count":0}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"op":"inc","value":3}'
  ]);

  const step = await runCli(["step", "--store", storeDir, "--process", "proc-1", "--adapter", "cu"]);
  assert.equal(step.result.status, "committed");

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(JSON.parse(status.snapshot.stateBytes).count, 3);
});

test("cli can publish remote outbox items over HTTP", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const received = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk.toString();
    });
    req.on("end", () => {
      received.push(JSON.parse(body));
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ id: "pub-1" }));
    });
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const address = server.address();
  const url = `http://127.0.0.1:${address.port}`;

  try {
    await runCli(["init", "--store", storeDir, "--process", "proc-1"]);
    await runCli([
      "ingest",
      "--store",
      storeDir,
      "--process",
      "proc-1",
      "--epoch",
      "1",
      "--nonce",
      "1",
      "--data",
      '{"op":"inc","emit":[{"targetProcessId":"proc-remote","messageId":"remote-1","op":"notify"}]}'
    ]);

    const step = await runCli([
      "step",
      "--store",
      storeDir,
      "--process",
      "proc-1",
      "--publish-url",
      url
    ]);

    assert.equal(step.result.publishAfter.published, 1);
    assert.equal(received.length, 1);
    assert.equal(received[0].type, "ao-message");
    assert.equal(received[0].message.target, "proc-remote");
    assert.equal(received[0].message.id, "remote-1");
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli can submit to scheduler and ingest returned assignment", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const received = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk.toString();
    });
    req.on("end", () => {
      received.push(JSON.parse(body));
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({
        assignmentId: "asg-scheduler-1",
        epoch: 7,
        nonce: 11,
        timestamp: 1234567890
      }));
    });
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const address = server.address();
  const url = `http://127.0.0.1:${address.port}`;

  try {
    await runCli(["init", "--store", storeDir, "--process", "proc-1"]);

    const submit = await runCli([
      "submit",
      "--store",
      storeDir,
      "--process",
      "proc-1",
      "--scheduler-url",
      url,
      "--message",
      "msg-submit-1",
      "--data",
      '{"op":"inc","value":4}'
    ]);

    assert.equal(submit.command, "submit");
    assert.equal(submit.record.assignmentId, "asg-scheduler-1");
    assert.equal(submit.record.epoch, 7);
    assert.equal(submit.record.nonce, 11);
    assert.equal(received.length, 1);
    assert.equal(received[0].type, "ao-message");
    assert.equal(received[0].message.target, "proc-1");

    const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
    assert.equal(status.pendingInbox.length, 1);
    assert.equal(status.pendingInbox[0].messageId, "msg-submit-1");
    assert.equal(status.pendingInbox[0].epoch, 7);
    assert.equal(status.pendingInbox[0].nonce, 11);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli init can load Lua module from file for cu adapter", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const luaFile = path.join(storeDir, "process.lua");
  await writeFile(luaFile, [
    "function handle(msg, state, env)",
    "  state = state or {}",
    "  state.count = (state.count or 0) + ((msg.value or 0) * 2)",
    "  return { state = state, logs = { 'lua-file', env.process.id } }",
    "end"
  ].join("\n"));

  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--lua-file", luaFile, "--state", '{"count":1}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"value":4}'
  ]);

  const step = await runCli(["step", "--store", storeDir, "--process", "proc-1", "--adapter", "cu"]);
  assert.equal(step.result.status, "committed");

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(JSON.parse(status.snapshot.stateBytes).count, 9);
});

test("cli can register module and run process by moduleId without embedding source", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const luaFile = path.join(storeDir, "registry.lua");
  await writeFile(luaFile, [
    "function handle(msg, state, env)",
    "  state = state or {}",
    "  state.total = (state.total or 2) + (msg.value or 0)",
    "  return { state = state, logs = { 'registry-file', tostring(env.message.nonce) } }",
    "end"
  ].join("\n"));

  await runCli(["register-module", "--store", storeDir, "--module", "math-mod", "--lua-file", luaFile]);
  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--module", "math-mod", "--state", '{"total":2}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "1",
    "--nonce",
    "1",
    "--data",
    '{"value":8}'
  ]);

  const step = await runCli(["step", "--store", storeDir, "--process", "proc-1", "--adapter", "cu"]);
  assert.equal(step.result.status, "committed");

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(JSON.parse(status.snapshot.stateBytes).total, 10);
});

test("cli Lua handlers can use env metadata", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const luaFile = path.join(storeDir, "env.lua");
  await writeFile(luaFile, [
    "function handle(msg, state, env)",
    "  state = state or {}",
    "  state.meta = env.process.id .. ':' .. tostring(env.message.epoch)",
    "  return { state = state, logs = { state.meta } }",
    "end"
  ].join("\n"));

  await runCli(["register-module", "--store", storeDir, "--module", "env-mod", "--lua-file", luaFile]);
  await runCli(["init", "--store", storeDir, "--process", "proc-1", "--module", "env-mod", "--state", '{}']);
  await runCli([
    "ingest",
    "--store",
    storeDir,
    "--process",
    "proc-1",
    "--epoch",
    "4",
    "--nonce",
    "2",
    "--data",
    '{}'
  ]);

  const step = await runCli(["step", "--store", storeDir, "--process", "proc-1", "--adapter", "cu"]);
  assert.equal(step.result.status, "committed");

  const status = await runCli(["status", "--store", storeDir, "--process", "proc-1"]);
  assert.equal(JSON.parse(status.snapshot.stateBytes).meta, "proc-1:4");
});

test("cli can publish latest checkpoint over HTTP", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const received = [];
  const server = http.createServer((req, res) => {
    if (req.method === "GET") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({
        type: "ans104-bundle",
        bundle: {
          version: "1.0.0",
          items: [
            {
              id: "chk-proc-1-1-100",
              tags: [{ name: "Content-Type", value: "application/octet-stream" }],
              data: {
                processId: "proc-1",
                checkpointId: "chk-proc-1-1-100",
                snapshotId: "snap-proc-1-1-100",
                epoch: 1,
                nonce: 100,
                stateHash: "hash-100",
                encoding: "json",
                state: '{"count":100}'
              }
            }
          ]
        }
      }));
      return;
    }

    let body = "";
    req.on("data", (chunk) => {
      body += chunk.toString();
    });
    req.on("end", () => {
      received.push(JSON.parse(body));
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ id: "bundle-1" }));
    });
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const address = server.address();
  const url = `http://127.0.0.1:${address.port}`;

  try {
    const restore = await runCli(["restore-checkpoint", "--store", storeDir, "--source-url", url]);
    assert.equal(restore.command, "restore-checkpoint");
    assert.equal(restore.restored.checkpoint.checkpointId, "chk-proc-1-1-100");

    const publish = await runCli(["publish-checkpoint", "--store", storeDir, "--process", "proc-1", "--publish-url", url]);
    assert.equal(publish.command, "publish-checkpoint");
    assert.equal(received.length, 1);
    assert.equal(received[0].type, "ans104-bundle");
    assert.equal(received[0].bundle.items[0].data.snapshotId, "snap-proc-1-1-100");
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli can publish checkpoint through arweave bundler flag", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  let received = null;
  const server = http.createServer((req, res) => {
    let body = Buffer.alloc(0);
    req.on("data", (chunk) => {
      body = Buffer.concat([body, chunk]);
    });
    req.on("end", () => {
      received = { url: req.url, body: body.toString("utf8") };
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ id: "bundle-2", status: "queued" }));
    });
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const url = `http://127.0.0.1:${server.address().port}`;

  try {
    await runCli(["restore-checkpoint", "--store", storeDir, "--source-url", `${url}/checkpoint-mock`]).catch(() => null);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }

  const server2 = http.createServer((req, res) => {
    if (req.method === "GET") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({
        type: "ans104-bundle",
        bundle: { version: "1.0.0", items: [{ id: "chk-proc-1-1-100", tags: [{ name: "Content-Type", value: "application/octet-stream" }], data: { processId: "proc-1", checkpointId: "chk-proc-1-1-100", snapshotId: "snap-proc-1-1-100", epoch: 1, nonce: 100, stateHash: "hash-100", encoding: "json", state: '{"count":100}' } }] }
      }));
      return;
    }
    let body = Buffer.alloc(0);
    req.on("data", (chunk) => {
      body = Buffer.concat([body, chunk]);
    });
    req.on("end", () => {
      received = { url: req.url, body: body.toString("utf8") };
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ id: "bundle-2", status: "queued" }));
    });
  });
  await new Promise((resolve) => server2.listen(0, resolve));
  const base = `http://127.0.0.1:${server2.address().port}`;

  try {
    await runCli(["restore-checkpoint", "--store", storeDir, "--source-url", `${base}/checkpoint`]);
    const result = await runCli(["publish-checkpoint", "--store", storeDir, "--process", "proc-1", "--arweave-bundler", base]);
    assert.equal(result.receipt.id, "bundle-2");
    assert.equal(received.url, "/tx?codec-device=ans104%401.0");
    assert.equal(JSON.parse(received.body).type, "ans104-bundle");
  } finally {
    await new Promise((resolve, reject) => server2.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli can restore through HyperBEAM gateway and scheduler flags", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const server = http.createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url.startsWith("/proc-hb~process@1.0/compute")) {
      res.end(JSON.stringify({
        type: "ans104-bundle",
        bundle: {
          version: "1.0.0",
          items: [{ id: "chk-proc-hb-1-5", tags: [{ name: "Content-Type", value: "application/octet-stream" }], data: { processId: "proc-hb", checkpointId: "chk-proc-hb-1-5", snapshotId: "snap-proc-hb-1-5", epoch: 1, nonce: 5, stateHash: "hash-15", encoding: "json", state: '{"count":5}' } }]
        }
      }));
      return;
    }

    res.end(JSON.stringify({
      items: [{
        message: { id: "msg-hb-6", target: "proc-hb", tags: [{ name: "Data-Protocol", value: "ao" }, { name: "Variant", value: "ao.TN.1" }, { name: "Type", value: "Message" }], data: { op: "inc", value: 1 } },
        assignment: { id: "asg-hb-6", tags: [{ name: "Data-Protocol", value: "ao" }, { name: "Variant", value: "ao.TN.1" }, { name: "Type", value: "Assignment" }, { name: "Process", value: "proc-hb" }, { name: "Epoch", value: "1" }, { name: "Nonce", value: "6" }, { name: "Message", value: "msg-hb-6" }, { name: "Timestamp", value: "1" }] }
      }]
    }));
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const base = `http://127.0.0.1:${server.address().port}`;

  try {
    const result = await runCli([
      "restore-tail",
      "--store",
      storeDir,
      "--process",
      "proc-hb",
      "--hb-gateway",
      base,
      "--hb-scheduler",
      base,
      "--replay"
    ]);
    assert.equal(result.restored.ingestedTailCount, 1);
    assert.equal(result.replay.processedCount, 1);

    const status = await runCli(["status", "--store", storeDir, "--process", "proc-hb"]);
    assert.equal(status.runtimeState.lastCommittedNonce, 6);
    assert.equal(JSON.parse(status.snapshot.stateBytes).count, 6);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli can restore checkpoint from remote payload", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const server = http.createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({
      type: "ans104-bundle",
      bundle: {
        version: "1.0.0",
        items: [
          {
            id: "chk-proc-7-3-9",
            tags: [{ name: "Content-Type", value: "application/octet-stream" }],
            data: {
              processId: "proc-7",
              checkpointId: "chk-proc-7-3-9",
              snapshotId: "snap-proc-7-3-9",
              epoch: 3,
              nonce: 9,
              stateHash: "hash-39",
              encoding: "json",
              state: '{"restored":true}'
            }
          }
        ]
      }
    }));
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const address = server.address();
  const url = `http://127.0.0.1:${address.port}`;

  try {
    const restore = await runCli(["restore-checkpoint", "--store", storeDir, "--source-url", url]);
    assert.equal(restore.restored.checkpoint.processId, "proc-7");

    const status = await runCli(["status", "--store", storeDir, "--process", "proc-7"]);
    assert.equal(status.runtimeState.lastCommittedEpoch, 3);
    assert.equal(JSON.parse(status.snapshot.stateBytes).restored, true);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});

test("cli can restore checkpoint and remote tail messages", async () => {
  const storeDir = await mkdtemp(path.join(tmpdir(), "pcu-cli-"));
  const server = http.createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/checkpoint") {
      res.end(JSON.stringify({
        type: "ans104-bundle",
        bundle: {
          version: "1.0.0",
          items: [
            {
              id: "chk-proc-8-2-10",
              tags: [{ name: "Content-Type", value: "application/octet-stream" }],
              data: {
                processId: "proc-8",
                checkpointId: "chk-proc-8-2-10",
                snapshotId: "snap-proc-8-2-10",
                epoch: 2,
                nonce: 10,
                stateHash: "hash-210",
                encoding: "json",
                state: '{"count":10}'
              }
            }
          ]
        }
      }));
      return;
    }

    res.end(JSON.stringify({
      items: [
        {
          message: {
            id: "msg-tail-11",
            target: "proc-8",
            tags: [
              { name: "Data-Protocol", value: "ao" },
              { name: "Variant", value: "ao.TN.1" },
              { name: "Type", value: "Message" }
            ],
            data: { op: "inc", value: 1 }
          },
          assignment: {
            id: "asg-tail-11",
            tags: [
              { name: "Data-Protocol", value: "ao" },
              { name: "Variant", value: "ao.TN.1" },
              { name: "Type", value: "Assignment" },
              { name: "Process", value: "proc-8" },
              { name: "Epoch", value: "2" },
              { name: "Nonce", value: "11" },
              { name: "Message", value: "msg-tail-11" },
              { name: "Timestamp", value: "123" }
            ]
          }
        },
        {
          message: {
            id: "msg-tail-9",
            target: "proc-8",
            tags: [
              { name: "Data-Protocol", value: "ao" },
              { name: "Variant", value: "ao.TN.1" },
              { name: "Type", value: "Message" }
            ],
            data: { op: "old" }
          },
          assignment: {
            id: "asg-tail-9",
            tags: [
              { name: "Data-Protocol", value: "ao" },
              { name: "Variant", value: "ao.TN.1" },
              { name: "Type", value: "Assignment" },
              { name: "Process", value: "proc-8" },
              { name: "Epoch", value: "2" },
              { name: "Nonce", value: "9" },
              { name: "Message", value: "msg-tail-9" },
              { name: "Timestamp", value: "122" }
            ]
          }
        }
      ]
    }));
  });
  await new Promise((resolve) => server.listen(0, resolve));
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;

  try {
    const restore = await runCli([
      "restore-tail",
      "--store",
      storeDir,
      "--process",
      "proc-8",
      "--checkpoint-url",
      `${baseUrl}/checkpoint`,
      "--tail-url",
      `${baseUrl}/tail`,
      "--replay"
    ]);
    assert.equal(restore.command, "restore-tail");
    assert.equal(restore.restored.ingestedTailCount, 1);
    assert.equal(restore.replay.status, "ok");
    assert.equal(restore.replay.processedCount, 1);

    const status = await runCli(["status", "--store", storeDir, "--process", "proc-8"]);
    assert.equal(status.runtimeState.lastCommittedNonce, 11);
    assert.equal(status.pendingInbox.length, 0);
    assert.equal(JSON.parse(status.snapshot.stateBytes).count, 11);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
});
