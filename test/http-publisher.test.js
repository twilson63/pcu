import test from "node:test";
import assert from "node:assert/strict";

import { createHttpPublisher } from "../src/adapters/http-publisher.js";

test("http publisher sends AO-shaped publish payloads", async () => {
  let captured = null;
  const publisher = createHttpPublisher({
    url: "http://example.test/publish",
    fetchImpl: async (_url, init) => {
      captured = JSON.parse(init.body);
      return {
        ok: true,
        status: 200,
        headers: {
          get(name) {
            return name === "content-type" ? "application/json" : null;
          }
        },
        async json() {
          return { id: "pub-1" };
        }
      };
    }
  });

  const receipt = await publisher.publish({
    sourceProcessId: "proc-1",
    sourceMessageId: "msg-1",
    targetProcessId: "proc-remote",
    mode: "publish",
    outboxItemId: "out-1",
    dataItem: { messageId: "remote-1", op: "notify" }
  });

  assert.equal(receipt.id, "pub-1");
  assert.equal(captured.type, "ao-message");
  assert.equal(captured.message.target, "proc-remote");
  assert.equal(captured.message.tags.find((tag) => tag.name === "Type").value, "Message");
  assert.equal(captured.source.processId, "proc-1");
});
