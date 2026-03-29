import { fetchCheckpointPayload, fetchTailAssignments } from "../ao/checkpoints.js";

function trimTrailingSlash(value) {
  return value.replace(/\/$/, "");
}

export function createHyperbeamGatewayAdapter({ baseUrl, processVersion = "process@1.0", fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    checkpointUrl(processId, { fresh = false, path = null } = {}) {
      const mode = fresh ? "now" : "compute";
      const suffix = path ? `/${String(path).replace(/^\//, "")}` : "";
      return `${root}/${processId}~${processVersion}/${mode}${suffix}`;
    },

    async fetchCheckpoint(processId, options = {}) {
      return fetchCheckpointPayload(this.checkpointUrl(processId, options), fetchImpl);
    }
  };
}

export function createHyperbeamSchedulerAdapter({ baseUrl, fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    tailUrl(processId, { fromEpoch = 0, fromNonce = 0, limit = 100 } = {}) {
      const url = new URL(`${root}/${processId}`);
      url.searchParams.set("from", `${fromEpoch}:${fromNonce}`);
      url.searchParams.set("limit", String(limit));
      return url.toString();
    },

    async fetchTail(processId, options = {}) {
      return fetchTailAssignments(this.tailUrl(processId, options), fetchImpl);
    }
  };
}

export function createHyperbeamMessagePusher({ baseUrl, processVersion = "process@1.0", fetchImpl = fetch, headers = {} }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    pushUrl(processId) {
      return `${root}/${processId}~${processVersion}/push`;
    },

    async publish(processId, payload) {
      const response = await fetchImpl(this.pushUrl(processId), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...headers
        },
        body: JSON.stringify(payload)
      });

      if (!response.ok) {
        throw new Error(`HyperBEAM push failed with status ${response.status}`);
      }

      return response.headers.get("content-type")?.includes("application/json")
        ? response.json()
        : { accepted: true, status: response.status };
    }
  };
}
