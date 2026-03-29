/** Normalize base URLs before appending protocol-specific paths. */
function trimTrailingSlash(value) {
  return value.replace(/\/$/, "");
}

/** Create an Arweave bundler client for ANS-104 uploads. */
export function createArweaveBundlerAdapter({ baseUrl, fetchImpl = fetch, headers = {} }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    /** Return the bundler upload path. */
    bundleUrl() {
      return `${root}/tx`;
    },

    /** Publish raw bundle bytes to a bundler-compatible `/tx` endpoint. */
    async publishBundleBytes(bytes, options = {}) {
      const query = options.codecDevice ? `?codec-device=${encodeURIComponent(options.codecDevice)}` : "";
      const response = await fetchImpl(`${this.bundleUrl()}${query}`, {
        method: "POST",
        headers: {
          "content-type": options.contentType ?? "application/octet-stream",
          ...headers
        },
        body: bytes
      });

      if (!response.ok) {
        throw new Error(`ANS-104 bundle publish failed with status ${response.status}`);
      }

      if (response.headers.get("content-type")?.includes("application/json")) {
        return response.json();
      }

      return {
        accepted: true,
        status: response.status,
        storage: "ans104"
      };
    }
  };
}

/** Create a read-only Arweave gateway client. */
export function createArweaveGatewayAdapter({ baseUrl, fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    /** Build the gateway URL for a tx id. */
    txUrl(id) {
      return `${root}/${id}`;
    },

    /** Fetch JSON content from a gateway transaction path. */
    async fetchJson(id) {
      const response = await fetchImpl(this.txUrl(id));
      if (!response.ok) {
        throw new Error(`Arweave gateway fetch failed with status ${response.status}`);
      }
      return response.json();
    }
  };
}
