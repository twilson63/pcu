import { fetchCheckpointPayload, fetchTailAssignments } from "./checkpoints.js";

/** Fetch a process checkpoint through a gateway-style `/checkpoints/{process}` path. */
export async function fetchCheckpointFromGateway({ gatewayUrl, processId, fetchImpl = fetch }) {
  const url = `${gatewayUrl.replace(/\/$/, "")}/checkpoints/${processId}`;
  return fetchCheckpointPayload(url, fetchImpl);
}

/** Fetch ordered tail messages through a scheduler-style `/tail` endpoint. */
export async function fetchTailFromScheduler({ schedulerUrl, processId, fromEpoch, fromNonce, fetchImpl = fetch }) {
  const url = new URL(`${schedulerUrl.replace(/\/$/, "")}/tail`);
  url.searchParams.set("process", processId);
  url.searchParams.set("fromEpoch", String(fromEpoch));
  url.searchParams.set("fromNonce", String(fromNonce));
  return fetchTailAssignments(url.toString(), fetchImpl);
}
