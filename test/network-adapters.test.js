import test from "node:test";
import assert from "node:assert/strict";

import {
  createHyperbeamGatewayAdapter,
  createHyperbeamMessagePusher,
  createHyperbeamSchedulerAdapter
} from "../src/adapters/hyperbeam.js";
import { createArweaveBundlerAdapter, createArweaveGatewayAdapter } from "../src/adapters/arweave.js";

test("HyperBEAM gateway adapter builds compute and now checkpoint URLs", () => {
  const adapter = createHyperbeamGatewayAdapter({ baseUrl: "http://hb.test" });
  assert.equal(adapter.checkpointUrl("proc-1"), "http://hb.test/proc-1~process@1.0/compute");
  assert.equal(adapter.checkpointUrl("proc-1", { fresh: true }), "http://hb.test/proc-1~process@1.0/now");
  assert.equal(adapter.checkpointUrl("proc-1", { path: "state/count" }), "http://hb.test/proc-1~process@1.0/compute/state/count");
});

test("HyperBEAM scheduler adapter builds tail URL", () => {
  const adapter = createHyperbeamSchedulerAdapter({ baseUrl: "http://hb-scheduler.test" });
  const url = adapter.tailUrl("proc-2", { fromEpoch: 3, fromNonce: 9, limit: 25 });
  assert.ok(url.startsWith("http://hb-scheduler.test/proc-2?"));
  assert.ok(url.includes("from=3%3A9"));
  assert.ok(url.includes("limit=25"));
});

test("HyperBEAM message pusher posts JSON to push endpoint", async () => {
  let request = null;
  const adapter = createHyperbeamMessagePusher({
    baseUrl: "http://hb.test",
    fetchImpl: async (url, init) => {
      request = { url, init };
      return {
        ok: true,
        status: 202,
        headers: { get: () => "application/json" },
        async json() {
          return { accepted: true, id: "push-1" };
        }
      };
    }
  });

  const result = await adapter.publish("proc-3", { message: { id: "msg-1" } });
  assert.equal(request.url, "http://hb.test/proc-3~process@1.0/push");
  assert.equal(JSON.parse(request.init.body).message.id, "msg-1");
  assert.equal(result.id, "push-1");
});

test("Arweave bundler adapter posts bytes to /tx", async () => {
  let request = null;
  const adapter = createArweaveBundlerAdapter({
    baseUrl: "http://bundler.test",
    fetchImpl: async (url, init) => {
      request = { url, init };
      return {
        ok: true,
        status: 200,
        headers: { get: () => "application/json" },
        async json() {
          return { id: "bundle-1", status: "queued" };
        }
      };
    }
  });

  const result = await adapter.publishBundleBytes(Buffer.from("bundle"), { codecDevice: "ans104@1.0" });
  assert.equal(request.url, "http://bundler.test/tx?codec-device=ans104%401.0");
  assert.equal(result.id, "bundle-1");
});

test("Arweave gateway adapter fetches JSON by id", async () => {
  let requestedUrl = null;
  const adapter = createArweaveGatewayAdapter({
    baseUrl: "http://gateway.test",
    fetchImpl: async (url) => {
      requestedUrl = url;
      return {
        ok: true,
        async json() {
          return { id: "tx-1" };
        }
      };
    }
  });

  const result = await adapter.fetchJson("tx-1");
  assert.equal(requestedUrl, "http://gateway.test/tx-1");
  assert.equal(result.id, "tx-1");
});
