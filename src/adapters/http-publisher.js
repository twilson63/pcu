import { outboxItemToAoPublishPayload } from "../ao/envelopes.js";

/** Create a generic HTTP publisher for AO-shaped outbox payloads. */
export function createHttpPublisher({ url, fetchImpl = fetch, headers = {} }) {
  return {
    /** POST one outbox item after converting it to the AO publish payload shape. */
    async publish(item) {
      const payload = outboxItemToAoPublishPayload(item);
      const response = await fetchImpl(url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...headers
        },
        body: JSON.stringify(payload)
      });

      if (!response.ok) {
        throw new Error(`Publish failed with status ${response.status}`);
      }

      const contentType = response.headers.get("content-type") ?? "";
      if (contentType.includes("application/json")) {
        return response.json();
      }
      return { ok: true, status: response.status, payload };
    }
  };
}
