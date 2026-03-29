function trimTrailingSlash(value) {
  return value.replace(/\/$/, "");
}

export function createArweaveBundlerAdapter({ baseUrl, fetchImpl = fetch, headers = {} }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    bundleUrl() {
      return `${root}/tx`;
    },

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

export function createArweaveGatewayAdapter({ baseUrl, fetchImpl = fetch }) {
  const root = trimTrailingSlash(baseUrl);

  return {
    txUrl(id) {
      return `${root}/${id}`;
    },

    async fetchJson(id) {
      const response = await fetchImpl(this.txUrl(id));
      if (!response.ok) {
        throw new Error(`Arweave gateway fetch failed with status ${response.status}`);
      }
      return response.json();
    }
  };
}
