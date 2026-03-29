import { fetchCheckpointPayload, fetchTailAssignments } from "../ao/checkpoints.js";

/** Normalize base URLs before appending HyperBEAM paths. */
function trimTrailingSlash(value) {
  return value.replace(/\/$/, "");
}

/** Create a HyperBEAM gateway client for process state reads. */
export function createHyperbeamGatewayAdapter({ baseUrl, processVersion = "process@1.0", fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    /** Build a `compute` or `now` checkpoint URL for a process. */
    checkpointUrl(processId, { fresh = false, path = null } = {}) {
      const mode = fresh ? "now" : "compute";
      const suffix = path ? `/${String(path).replace(/^\//, "")}` : "";
      return `${root}/${processId}~${processVersion}/${mode}${suffix}`;
    },

    /** Fetch a checkpoint payload from HyperBEAM. */
    async fetchCheckpoint(processId, options = {}) {
      return fetchCheckpointPayload(this.checkpointUrl(processId, options), fetchImpl);
    }
  };
}

/** Create a HyperBEAM scheduler client for tail reads. */
export function createHyperbeamSchedulerAdapter({ baseUrl, fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    /** Build the scheduler tail URL for a process cursor. */
    tailUrl(processId, { fromEpoch = 0, fromNonce = 0, limit = 100 } = {}) {
      const url = new URL(`${root}/${processId}`);
      url.searchParams.set("from", `${fromEpoch}:${fromNonce}`);
      url.searchParams.set("limit", String(limit));
      return url.toString();
    },

    /** Fetch and normalize the remote process tail. */
    async fetchTail(processId, options = {}) {
      return fetchTailAssignments(this.tailUrl(processId, options), fetchImpl);
    }
  };
}

/** Create a HyperBEAM push client for outbound messages. */
export function createHyperbeamMessagePusher({ baseUrl, processVersion = "process@1.0", fetchImpl = fetch, headers = {} }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    /** Build the process push endpoint URL. */
    pushUrl(processId) {
      return `${root}/${processId}~${processVersion}/push`;
    },

    /** Publish a JSON payload to the HyperBEAM push endpoint. */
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
