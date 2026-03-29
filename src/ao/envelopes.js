/** Build the common AO tag prefix used by prototype envelopes. */
function baseTags(type) {
  return [
    { name: "Data-Protocol", value: "ao" },
    { name: "Variant", value: "ao.TN.1" },
    { name: "Type", value: type }
  ];
}

/** Convert an AO tag array into a simple lookup object. */
function tagsToObject(tags = []) {
  const result = {};
  for (const tag of tags) {
    if (tag?.name) result[tag.name] = tag.value;
  }
  return result;
}

/** Create a prototype AO message envelope. */
export function createAoMessageEnvelope({ processId, messageId, assignmentId, data = {}, tags = [] }) {
  return {
    id: messageId,
    target: processId,
    tags: [...baseTags("Message"), ...tags],
    data,
    assignmentId
  };
}

/** Create a prototype AO assignment envelope with ordering metadata. */
export function createAoAssignmentEnvelope({ processId, assignmentId, messageId, epoch, nonce, timestamp = Date.now(), tags = [] }) {
  return {
    id: assignmentId,
    tags: [
      ...baseTags("Assignment"),
      { name: "Process", value: processId },
      { name: "Epoch", value: String(epoch) },
      { name: "Nonce", value: String(nonce) },
      { name: "Message", value: messageId },
      { name: "Timestamp", value: String(timestamp) },
      ...tags
    ]
  };
}

/** Normalize AO message + assignment envelopes into the harness inbox record shape. */
export function assignedMessageFromAo({ message, assignment }) {
  const messageTags = tagsToObject(message?.tags);
  const assignmentTags = tagsToObject(assignment?.tags);

  if (messageTags["Data-Protocol"] !== "ao" || messageTags.Type !== "Message") {
    throw new Error("Invalid AO message envelope");
  }
  if (assignmentTags["Data-Protocol"] !== "ao" || assignmentTags.Type !== "Assignment") {
    throw new Error("Invalid AO assignment envelope");
  }

  const processId = assignmentTags.Process ?? message.target;
  const epoch = Number(assignmentTags.Epoch);
  const nonce = Number(assignmentTags.Nonce);

  if (!processId || Number.isNaN(epoch) || Number.isNaN(nonce)) {
    throw new Error("AO assignment envelope missing Process/Epoch/Nonce");
  }

  return {
    version: 1,
    processId,
    messageId: message.id ?? assignmentTags.Message,
    assignmentId: assignment.id,
    epoch,
    nonce,
    messageDataItem: message.data ?? {},
    assignmentDataItem: assignment
  };
}

/** Convert a persisted outbox item into an AO message envelope. */
export function outboxItemToAoMessage(item) {
  const dataItem = item.dataItem ?? {};
  return createAoMessageEnvelope({
    processId: item.targetProcessId,
    messageId: dataItem.messageId ?? item.outboxItemId,
    assignmentId: dataItem.assignmentId,
    data: dataItem,
    tags: dataItem.tags ?? []
  });
}

/** Wrap a message publish in the small AO-shaped HTTP payload used by this prototype. */
export function outboxItemToAoPublishPayload(item) {
  return {
    type: "ao-message",
    message: outboxItemToAoMessage(item),
    source: {
      processId: item.sourceProcessId,
      messageId: item.sourceMessageId,
      mode: item.mode
    }
  };
}

/** Build an ANS-104-style checkpoint bundle payload from checkpoint metadata and snapshot bytes. */
export function checkpointToAns104Payload({ checkpoint, snapshot }) {
  if (!checkpoint || !snapshot) {
    throw new Error("checkpoint and snapshot are required");
  }

  const data = {
    processId: checkpoint.processId,
    checkpointId: checkpoint.checkpointId,
    snapshotId: checkpoint.snapshotId,
    epoch: checkpoint.epoch,
    nonce: checkpoint.nonce,
    stateHash: checkpoint.stateHash,
    encoding: checkpoint.contentEncoding,
    state: snapshot.stateBytes
  };

  return {
    type: "ans104-bundle",
    bundle: {
      version: "1.0.0",
      items: [
        {
          id: checkpoint.checkpointId,
          owner: checkpoint.processId,
          tags: [
            { name: "Bundle-Format", value: "ans-104" },
            { name: "Bundle-Version", value: "1.0.0" },
            { name: "Data-Protocol", value: "ao" },
            { name: "Type", value: "Checkpoint" },
            { name: "Process", value: checkpoint.processId },
            { name: "Snapshot", value: checkpoint.snapshotId },
            { name: "Epoch", value: String(checkpoint.epoch) },
            { name: "Nonce", value: String(checkpoint.nonce) },
            { name: "State-Hash", value: checkpoint.stateHash },
            { name: "Content-Type", value: checkpoint.contentType },
            { name: "Content-Encoding", value: checkpoint.contentEncoding }
          ],
          data
        }
      ]
    }
  };
}
