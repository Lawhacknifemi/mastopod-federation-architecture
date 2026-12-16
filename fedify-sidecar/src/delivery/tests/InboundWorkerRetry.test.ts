vi.mock("../../utils/logger.js", () => {
  const noop = () => {};
  const logger = { info: noop, warn: noop, error: noop, debug: noop };
  return { logger, default: logger };
});

import { createServer, type Server } from "node:http";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createVerifiedInboundEnvelope, type InboundEnvelope } from "../../queue/sidecar-redis-queue.js";
import { InboundIdempotencyGuard } from "../InboundIdempotencyGuard.js";
import { InboundWorker } from "../inbound-worker.js";
import { ProviderAnnounceGuard } from "../ProviderAnnounceGuard.js";

class TestInboundWorker extends InboundWorker {
  async run(messageId: string, envelope: InboundEnvelope): Promise<void> {
    return this.processEnvelope(messageId, envelope);
  }
}

/** A worker whose forward to ActivityPods always fails in a way worth retrying. */
function setup(enqueueInbound: ReturnType<typeof vi.fn>, park: ReturnType<typeof vi.fn> = vi.fn()) {
  const order: string[] = [];
  const queue = {
    enqueueInbound: vi.fn(async (envelope: InboundEnvelope) => {
      await enqueueInbound(envelope);
      order.push("stored");
    }),
    ack: vi.fn(async () => {
      order.push("acked");
    }),
    moveToDlq: vi.fn(async (_type: string, _envelope: InboundEnvelope, reason: string) => {
      await park(reason);
      order.push("parked");
    }),
    isDomainBlocked: vi.fn(async () => false),
  };
  const worker = new TestInboundWorker(queue as never, {} as never, {
    concurrency: 1,
    activityPodsUrl: "http://127.0.0.1:1",
    activityPodsToken: "test",
    requestTimeoutMs: 1000,
    userAgent: "test",
    fedifyRuntimeIntegrationEnabled: false,
  });
  const envelope = createVerifiedInboundEnvelope({
    path: "/inbox",
    body: JSON.stringify({
      id: "https://remote.example/activities/1",
      type: "Like",
      actor: "https://remote.example/users/bob",
      object: "http://localhost:3000/alice/data/1",
      to: ["http://localhost:3000/alice"],
    }),
    remoteIp: "127.0.0.1",
    verifiedActorUri: "https://remote.example/users/bob",
    headers: {},
  });
  return { worker, queue, envelope, order };
}

describe("InboundWorker retry", () => {
  it("stores the retry, with its time, before forgetting the entry", async () => {
    const { worker, queue, envelope, order } = setup(vi.fn());
    const before = Date.now();
    await worker.run("msg-1", envelope);
    expect(order).toEqual(["stored", "acked"]);
    const retry = queue.enqueueInbound.mock.calls[0]![0];
    expect(retry.attempt).toBe(envelope.attempt + 1);
    expect(retry.notBeforeMs).toBeGreaterThan(before);
  });

  const redisDown = () => vi.fn().mockRejectedValue(new Error("redis unavailable"));

  it("parks the entry, rather than dropping it, when the retry cannot be stored", async () => {
    const { worker, queue, envelope, order } = setup(redisDown());
    await worker.run("msg-2", envelope);
    expect(order).toEqual(["parked", "acked"]);
    expect(queue.moveToDlq.mock.calls[0]![2]).toContain("redis unavailable");
  });

  it("leaves the entry pending when it can be neither retried nor parked", async () => {
    const { worker, queue, envelope } = setup(redisDown(), redisDown());
    await expect(worker.run("msg-3", envelope)).rejects.toThrow("redis unavailable");
    expect(queue.ack).not.toHaveBeenCalled();
  });

  it("parks a rejected entry before forgetting it", async () => {
    const { worker, envelope, order } = setup(vi.fn());
    await worker.run("msg-4", { ...envelope, body: "not json" });
    expect(order).toEqual(["parked", "acked"]);
  });
});

describe("InboundWorker duplicates", () => {
  let activityPods: Server;
  let url: string;
  let statuses: number[];
  let received: number;

  beforeAll(async () => {
    activityPods = createServer((req, res) => {
      received += 1;
      req.resume();
      setTimeout(() => res.writeHead(statuses.shift() ?? 202).end(), 50);
    });
    await new Promise<void>((resolve) => activityPods.listen(0, "127.0.0.1", resolve));
    url = `http://127.0.0.1:${(activityPods.address() as { port: number }).port}`;
  });
  afterAll(() => {
    activityPods.close();
  });
  beforeEach(() => {
    statuses = [];
    received = 0;
  });

  /** The real guards over just enough of Redis: SET with NX, and GET. */
  function build() {
    const keys = new Map<string, string>();
    const redis = {
      set: async (key: string, value: string, ...options: unknown[]) => {
        if (options.includes("NX") && keys.has(key)) return null;
        keys.set(key, value);
        return "OK";
      },
      get: async (key: string) => keys.get(key) ?? null,
    };
    const queue = {
      enqueueInbound: vi.fn(async (_envelope: InboundEnvelope) => {}),
      ack: vi.fn(async () => {}),
      moveToDlq: vi.fn(async () => {}),
      isDomainBlocked: vi.fn(async () => false),
    };
    const redpanda = { publishToStream2: async () => {}, publishTombstone: async () => {} };
    const worker = new TestInboundWorker(queue as never, redpanda as never, {
      concurrency: 1,
      activityPodsUrl: url,
      activityPodsToken: "test",
      requestTimeoutMs: 1000,
      userAgent: "test",
      fedifyRuntimeIntegrationEnabled: false,
      inboundIdempotencyGuard: new InboundIdempotencyGuard(redis as never),
      announceAggregator: new ProviderAnnounceGuard(redis as never),
    });
    return { worker, queue };
  }

  const activity = (type: string) =>
    createVerifiedInboundEnvelope({
      path: "/alice/inbox",
      body: JSON.stringify({
        id: `https://remote.example/activities/${type}`,
        type,
        actor: "https://remote.example/users/bob",
        object: "http://localhost:3000/alice/data/1",
        to: ["http://localhost:3000/alice"],
      }),
      remoteIp: "127.0.0.1",
      verifiedActorUri: "https://remote.example/users/bob",
      headers: {},
    });

  for (const type of ["Like", "Announce"]) {
    it(`forwards the retry of a ${type} instead of calling it a duplicate`, async () => {
      statuses = [503];
      const { worker, queue } = build();
      await worker.run("msg-1", activity(type));
      const retry = queue.enqueueInbound.mock.calls[0]![0];
      await worker.run("msg-2", { ...retry, notBeforeMs: 0 });
      expect(received).toBe(2);
    });
  }

  it("forwards an entry reclaimed after a crash", async () => {
    const { worker } = build();
    const envelope = activity("Like");
    await worker.run("msg-1", envelope); // as far as the guards can tell, this is the crashed attempt
    await worker.run("msg-1", envelope);
    expect(received).toBe(2);
  });

  it("still suppresses the same activity sent again by the other server", async () => {
    const { worker } = build();
    await worker.run("msg-1", activity("Like"));
    await worker.run("msg-2", activity("Like"));
    expect(received).toBe(1);
  });

  it("forwards once when a slow entry is handed over again while still running", async () => {
    const { worker } = build();
    const envelope = activity("Like");
    await Promise.all([worker.run("msg-1", envelope), worker.run("msg-1", envelope)]);
    expect(received).toBe(1);
  });
});
