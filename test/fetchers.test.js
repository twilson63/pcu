import test from "node:test";
import assert from "node:assert/strict";

import { fetchCheckpointFromGateway, fetchTailFromScheduler } from "../src/ao/fetchers.js";

test("gateway checkpoint fetch helper hits process checkpoint path", async () => {
  let requestedUrl = null;
  const payload = await fetchCheckpointFromGateway({
    gatewayUrl: "http://gateway.test/api",
    processId: "proc-1",
    fetchImpl: async (url) => {
      requestedUrl = url;
      return {
        ok: true,
        async json() {
          return { type: "ans104-bundle", bundle: { version: "1.0.0", items: [{ data: { processId: "proc-1", epoch: 1, nonce: 1, state: "{}" } }] } };
        }
      };
    }
  });

  assert.equal(requestedUrl, "http://gateway.test/api/checkpoints/proc-1");
  assert.equal(payload.type, "ans104-bundle");
});

test("scheduler tail fetch helper normalizes assigned messages", async () => {
  let requestedUrl = null;
  const records = await fetchTailFromScheduler({
    schedulerUrl: "http://scheduler.test",
    processId: "proc-2",
    fromEpoch: 3,
    fromNonce: 9,
    fetchImpl: async (url) => {
      requestedUrl = url;
      return {
        ok: true,
        async json() {
          return {
            items: [
              {
                message: {
                  id: "msg-10",
                  target: "proc-2",
                  tags: [
                    { name: "Data-Protocol", value: "ao" },
                    { name: "Variant", value: "ao.TN.1" },
                    { name: "Type", value: "Message" }
                  ],
                  data: { op: "inc" }
                },
                assignment: {
                  id: "asg-10",
                  tags: [
                    { name: "Data-Protocol", value: "ao" },
                    { name: "Variant", value: "ao.TN.1" },
                    { name: "Type", value: "Assignment" },
                    { name: "Process", value: "proc-2" },
                    { name: "Epoch", value: "3" },
                    { name: "Nonce", value: "10" },
                    { name: "Message", value: "msg-10" },
                    { name: "Timestamp", value: "123" }
                  ]
                }
              }
            ]
          };
        }
      };
    }
  });

  assert.ok(requestedUrl.includes("process=proc-2"));
  assert.ok(requestedUrl.includes("fromEpoch=3"));
  assert.ok(requestedUrl.includes("fromNonce=9"));
  assert.equal(records.length, 1);
  assert.equal(records[0].messageId, "msg-10");
  assert.equal(records[0].nonce, 10);
});
