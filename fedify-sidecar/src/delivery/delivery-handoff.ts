/**
 * POST /webhook/delivery: ActivityPods hands a delivery over to the sidecar.
 *
 * ActivityPods keeps its own persistent job until this answers 202, so 202 means "stored". Nothing
 * else may answer 202. The call is repeatable: a delivery already queued is not queued again, and
 * recipients sharing an inbox become one delivery.
 *
 * Unlike /webhook/outbox this publishes no events; it only delivers.
 */
import { timingSafeEqual } from "node:crypto";
import type { OutboundJob, RedisStreamsQueue } from "../queue/sidecar-redis-queue.js";
import {
  applyActivityPubOutboundDeliveryPolicy,
  type ActivityPubOutboundDeliveryPolicy,
} from "../protocol-bridge/projectors/activitypub/ActivityPubDeliveryPolicy.js";
import {
  evaluateOutboundWebhookBackpressure,
  normalizeAndDedupeOutboundTargets,
  OutboundWebhookValidationError,
  type OutboundWebhookBackpressureConfig,
} from "./outbound-webhook.js";

export interface DeliveryHandoffDeps {
  queue: Pick<RedisStreamsQueue, "enqueueOutboundOnce" | "getPendingCount" | "getStreamLength">;
  policy: ActivityPubOutboundDeliveryPolicy;
  backpressure: OutboundWebhookBackpressureConfig;
  maxAttempts: number;
}

export interface DeliveryHandoffReply {
  status: 202 | 400 | 413 | 503;
  body: Record<string, unknown>;
  retryAfterSeconds?: number;
}

/** An unset token authorizes nobody. */
export function isAuthorizedHandoff(header: string | undefined, token: string): boolean {
  const expected = Buffer.from(`Bearer ${token}`);
  const supplied = Buffer.from(header ?? "");
  return token.length > 0 && supplied.length === expected.length && timingSafeEqual(supplied, expected);
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && !Array.isArray(value);

const refuse = (code: string, error: string, status: 400 | 413 = 400): DeliveryHandoffReply =>
  ({ status, body: { error, code } });

export async function acceptDeliveryHandoff(
  body: unknown,
  deps: DeliveryHandoffDeps,
): Promise<DeliveryHandoffReply> {
  const { actorUri, activityId, activity, targets } = isRecord(body) ? body : ({} as Record<string, unknown>);
  if (typeof actorUri !== "string" || !actorUri || typeof activityId !== "string" || !activityId) {
    return refuse("HANDOFF_INVALID", "actorUri and activityId are required.");
  }
  if (!isRecord(activity)) {
    return refuse("HANDOFF_INVALID", "activity must be an object.");
  }

  let normalized;
  try {
    normalized = normalizeAndDedupeOutboundTargets(targets, deps.backpressure);
  } catch (error) {
    if (!(error instanceof OutboundWebhookValidationError)) throw error;
    return refuse(error.code, error.message, error.statusCode === 413 ? 413 : 400);
  }
  // Accepting some and dropping others would lose deliveries without anyone knowing.
  if (normalized.targets.length === 0 || normalized.invalidTargetCount > 0) {
    return refuse("HANDOFF_TARGETS_UNUSABLE", "Every target needs a usable inbox URL.");
  }

  const [pendingCount, streamLength] = await Promise.all([
    deps.queue.getPendingCount("outbound"),
    deps.queue.getStreamLength("outbound"),
  ]);
  const pressure = evaluateOutboundWebhookBackpressure({ pendingCount, streamLength }, deps.backpressure);
  if (pressure.reject) {
    return {
      status: 503,
      body: { error: "Outbound delivery queue is under backpressure", reason: pressure.reason },
      ...(pressure.retryAfterSeconds ? { retryAfterSeconds: pressure.retryAfterSeconds } : {}),
    };
  }

  const jobs: OutboundJob[] = normalized.targets.map((target) => ({
    jobId: `${activityId}::${target.deliveryUrl}`,
    activityId,
    actorUri,
    activity: JSON.stringify(
      applyActivityPubOutboundDeliveryPolicy(activity, target.targetDomain, undefined, deps.policy),
    ),
    targetInbox: target.deliveryUrl,
    targetDomain: target.targetDomain,
    attempt: 0,
    maxAttempts: deps.maxAttempts,
    notBeforeMs: 0,
  }));

  const { enqueued, duplicates } = await deps.queue.enqueueOutboundOnce(jobs);
  return { status: 202, body: { accepted: true, enqueued, duplicates } };
}
