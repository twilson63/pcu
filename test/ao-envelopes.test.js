import test from "node:test";
import assert from "node:assert/strict";

import {
  assignedMessageFromAo,
  checkpointToAns104Payload,
  createAoAssignmentEnvelope,
  createAoMessageEnvelope,
  outboxItemToAoMessage
} from "../src/ao/envelopes.js";

test("AO envelopes normalize into assigned message records", () => {
  const message = createAoMessageEnvelope({
    processId: "proc-1",
    messageId: "msg-1",
    assignmentId: "asg-1",
    data: { op: "inc", value: 2 }
  });
  const assignment = createAoAssignmentEnvelope({
    processId: "proc-1",
    assignmentId: "asg-1",
    messageId: "msg-1",
    epoch: 1,
    nonce: 2
  });

  const record = assignedMessageFromAo({ message, assignment });
  assert.equal(record.processId, "proc-1");
  assert.equal(record.epoch, 1);
  assert.equal(record.nonce, 2);
  assert.equal(record.messageDataItem.op, "inc");
});

test("outbox items convert into AO message envelopes", () => {
  const envelope = outboxItemToAoMessage({
    outboxItemId: "out-1",
    targetProcessId: "proc-2",
    dataItem: { messageId: "msg-2", op: "notify" }
  });

  assert.equal(envelope.target, "proc-2");
  assert.equal(envelope.id, "msg-2");
  assert.equal(envelope.tags.find((tag) => tag.name === "Type").value, "Message");
});

test("checkpoint records convert into ANS-104-style bundle payloads", () => {
  const payload = checkpointToAns104Payload({
    checkpoint: {
      checkpointId: "chk-proc-1-1-100",
      processId: "proc-1",
      snapshotId: "snap-proc-1-1-100",
      epoch: 1,
      nonce: 100,
      stateHash: "hash-100",
      contentType: "application/octet-stream",
      contentEncoding: "json"
    },
    snapshot: {
      stateBytes: '{"count":100}'
    }
  });

  assert.equal(payload.type, "ans104-bundle");
  assert.equal(payload.bundle.items.length, 1);
  assert.equal(payload.bundle.items[0].tags.find((tag) => tag.name === "Type").value, "Checkpoint");
  assert.equal(payload.bundle.items[0].data.snapshotId, "snap-proc-1-1-100");
  assert.equal(payload.bundle.items[0].data.state, '{"count":100}');
});
