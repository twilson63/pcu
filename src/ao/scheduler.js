import { createAoAssignmentEnvelope } from "./envelopes.js";

export function createSchedulerClient({ url, fetchImpl = fetch, headers = {} }) {
  return {
    async submitMessage(message) {
      const response = await fetchImpl(url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...headers
        },
        body: JSON.stringify({ type: "ao-message", message })
      });

      if (!response.ok) {
        throw new Error(`Scheduler submit failed with status ${response.status}`);
      }

      const body = await response.json();
      const assignment = body.assignment ?? createAoAssignmentEnvelope({
        processId: message.target,
        assignmentId: body.assignmentId ?? `asg-${message.id}`,
        messageId: message.id,
        epoch: body.epoch ?? 1,
        nonce: body.nonce ?? 1,
        timestamp: body.timestamp ?? Date.now()
      });

      return {
        message,
        assignment,
        schedulerResponse: body
      };
    }
  };
}
