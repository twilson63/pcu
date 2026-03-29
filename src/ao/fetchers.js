import { fetchCheckpointPayload, fetchTailAssignments } from "./checkpoints.js";

export async function fetchCheckpointFromGateway({ gatewayUrl, processId, fetchImpl = fetch }) {
  const url = `${gatewayUrl.replace(/\/$/, "")}/checkpoints/${processId}`;
  return fetchCheckpointPayload(url, fetchImpl);
}

export async function fetchTailFromScheduler({ schedulerUrl, processId, fromEpoch, fromNonce, fetchImpl = fetch }) {
  const url = new URL(`${schedulerUrl.replace(/\/$/, "")}/tail`);
  url.searchParams.set("process", processId);
  url.searchParams.set("fromEpoch", String(fromEpoch));
  url.searchParams.set("fromNonce", String(fromNonce));
  return fetchTailAssignments(url.toString(), fetchImpl);
}
