import { describe, expect, it, vi } from "vitest";
import { DEFAULT_ACTIVITYPUB_OUTBOUND_DELIVERY_POLICY } from "../../protocol-bridge/projectors/activitypub/ActivityPubDeliveryPolicy.js";
import { acceptDeliveryHandoff, isAuthorizedHandoff, type DeliveryHandoffDeps } from "../delivery-handoff.js";

const activity = { id: "https://pod.example/alice/data/1", type: "Create", actor: "https://pod.example/alice" };
const request = (targets: unknown) => ({
  actorUri: activity.actor,
  activityId: activity.id,
  activity,
  targets,
});

function deps(pending = 0) {
  const enqueueOutboundOnce = vi.fn(async (jobs: unknown[]) => ({ enqueued: jobs.length, duplicates: 0 }));
  const value: DeliveryHandoffDeps = {
    queue: {
      enqueueOutboundOnce,
      getPendingCount: async () => pending,
      getStreamLength: async () => pending,
    },
    policy: DEFAULT_ACTIVITYPUB_OUTBOUND_DELIVERY_POLICY,
    backpressure: { maxPending: 10, maxQueueDepth: 0, retryAfterSeconds: 7, maxTargetsPerRequest: 100 },
    maxAttempts: 4,
  };
  return { value, enqueueOutboundOnce };
}

describe("delivery handoff", () => {
  it("queues one job per delivery address, using the shared inbox", async () => {
    const { value, enqueueOutboundOnce } = deps();
    const reply = await acceptDeliveryHandoff(
      request([
        { inboxUrl: "https://a.example/users/1/inbox", sharedInboxUrl: "https://a.example/inbox" },
        { inboxUrl: "https://a.example/users/2/inbox", sharedInboxUrl: "https://a.example/inbox" },
        { inboxUrl: "https://b.example/users/3/inbox" },
      ]),
      value,
    );
    expect(reply.status).toBe(202);
    const jobs = enqueueOutboundOnce.mock.calls[0]![0] as Array<Record<string, unknown>>;
    expect(jobs.map((job) => job["jobId"])).toEqual([
      `${activity.id}::https://a.example/inbox`,
      `${activity.id}::https://b.example/users/3/inbox`,
    ]);
    expect(jobs[0]).toMatchObject({ actorUri: activity.actor, attempt: 0, maxAttempts: 4, notBeforeMs: 0 });
    expect(JSON.parse(jobs[0]!["activity"] as string)).toEqual(activity);
  });

  it("stores nothing and refuses when any target or field is unusable", async () => {
    for (const body of [
      request([]),
      request("https://a.example/inbox"),
      request([{ inboxUrl: "http://10.0.0.5/inbox" }]),
      request([{ inboxUrl: "https://a.example/inbox" }, { inboxUrl: "nonsense" }]),
      { ...request([{ inboxUrl: "https://a.example/inbox" }]), activityId: "" },
      { ...request([{ inboxUrl: "https://a.example/inbox" }]), activity: "text" },
      null,
    ]) {
      const { value, enqueueOutboundOnce } = deps();
      expect((await acceptDeliveryHandoff(body, value)).status).toBe(400);
      expect(enqueueOutboundOnce).not.toHaveBeenCalled();
    }
  });

  it("asks the caller to come back later when the queue is full", async () => {
    const { value, enqueueOutboundOnce } = deps(10);
    const reply = await acceptDeliveryHandoff(request([{ inboxUrl: "https://a.example/inbox" }]), value);
    expect([reply.status, reply.retryAfterSeconds]).toEqual([503, 7]);
    expect(enqueueOutboundOnce).not.toHaveBeenCalled();
  });

  it("never answers 202 when storing fails", async () => {
    const { value } = deps();
    value.queue.enqueueOutboundOnce = async () => {
      throw new Error("redis unavailable");
    };
    await expect(acceptDeliveryHandoff(request([{ inboxUrl: "https://a.example/inbox" }]), value)).rejects.toThrow(
      "redis unavailable",
    );
  });

  it("requires the exact token, and a token to be set", () => {
    expect(isAuthorizedHandoff("Bearer s3", "s3")).toBe(true);
    for (const header of [undefined, "", "Bearer ", "Bearer s4", "s3", "Bearer s3x"]) {
      expect(isAuthorizedHandoff(header, "s3")).toBe(false);
    }
    expect(isAuthorizedHandoff("Bearer ", "")).toBe(false);
  });
});
