/**
 * Delivery must not lose work: retries wait their turn, crashes are recovered, and a handoff that is
 * repeated queues nothing twice. Needs a real, disposable Redis (it is flushed):
 *
 *   REDIS_TEST_URL=redis://127.0.0.1:6399 npx vitest run src/delivery/tests/DeliveryDurability.redis.test.ts
 */
vi.mock("../../utils/logger.js", () => {
  const noop = () => {};
  const logger = { info: noop, warn: noop, error: noop, debug: noop };
  return { logger, default: logger };
});

import { createServer, type Server } from "node:http";
import { createClient } from "redis";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { RedisStreamsQueue, type OutboundJob } from "../../queue/sidecar-redis-queue.js";
import { createOutboundWorker, type OutboundWorker } from "../outbound-worker.js";

const redisUrl = process.env["REDIS_TEST_URL"];
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe.skipIf(!redisUrl)("outbound delivery durability (real Redis)", () => {
  let server: Server;
  let inbox: string;
  let requests: number;
  let respond: { status: number; delayMs: number };
  let admin: ReturnType<typeof createClient>;
  let running: Array<{ worker: OutboundWorker; queue: RedisStreamsQueue }>;
  let queues: RedisStreamsQueue[];

  beforeAll(async () => {
    server = createServer((req, res) => {
      requests += 1;
      req.resume();
      setTimeout(() => res.writeHead(respond.status).end(), respond.delayMs);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    inbox = `http://127.0.0.1:${(server.address() as { port: number }).port}/inbox`;
    admin = createClient({ url: redisUrl });
    await admin.connect();
  });

  afterAll(async () => {
    await admin.quit();
    server.close();
  });

  beforeEach(async () => {
    await admin.flushDb();
    requests = 0;
    respond = { status: 202, delayMs: 0 };
    running = [];
    queues = [];
  });

  afterEach(async () => {
    for (const { worker, queue } of running) {
      const stopped = worker.stop();
      // The consume loop only notices the stop when something arrives.
      await queue.enqueueOutbound(job({ jobId: "wake-up" }));
      await stopped;
    }
    await sleep(300);
    await Promise.all(queues.map((queue) => queue.disconnect()));
  });

  function job(overrides: Partial<OutboundJob> = {}): OutboundJob {
    return {
      jobId: `activity-1::${inbox}`,
      activityId: "activity-1",
      actorUri: "http://localhost:3000/alice",
      activity: JSON.stringify({ id: "activity-1", type: "Create" }),
      targetInbox: inbox,
      targetDomain: "127.0.0.1",
      attempt: 0,
      maxAttempts: 5,
      notBeforeMs: 0,
      ...overrides,
    };
  }

  async function connect(consumerId: string): Promise<RedisStreamsQueue> {
    const queue = new RedisStreamsQueue({ redisUrl, consumerId, blockTimeoutMs: 100, claimIdleTimeMs: 250 });
    await queue.connect();
    queues.push(queue);
    return queue;
  }

  async function startWorker(consumerId = "worker-a"): Promise<RedisStreamsQueue> {
    const queue = await connect(consumerId);
    const signer = {
      signOne: async () => ({ ok: true, signedHeaders: { date: new Date().toUTCString(), signature: "test" } }),
    };
    const redpanda = { publishToStream1: async () => {}, publishToStream2: async () => {} };
    const worker = createOutboundWorker(queue, signer as never, redpanda as never);
    void worker.start();
    running.push({ worker, queue });
    return queue;
  }

  it("keeps a retry waiting instead of dead-lettering it", async () => {
    respond.status = 503;
    const queue = await startWorker();
    await queue.enqueueOutbound(job());
    await sleep(2500);
    expect(requests).toBe(1);
    expect(await queue.getDlqLength("outbound")).toBe(0);
    expect(await queue.getDelayedOutboundCount()).toBe(1);
  });

  it("sends a delayed job when its time comes, and not before", async () => {
    const queue = await startWorker();
    await queue.enqueueOutbound(job({ notBeforeMs: Date.now() + 1500 }));
    await sleep(900);
    expect(requests).toBe(0);
    await sleep(1500);
    expect(requests).toBe(1);
    expect(await queue.getDelayedOutboundCount()).toBe(0);
  });

  it("sends a job whose first worker died after claiming it", async () => {
    const dying = await connect("worker-dying");
    await dying.enqueueOutbound(job());
    for await (const { messageId, job: taken } of dying.consumeOutbound()) {
      await dying.checkIdempotency(taken, messageId); // claimed, then the process dies: no send, no ack
      break;
    }
    await sleep(300);
    await startWorker("worker-restarted");
    await sleep(1500);
    expect(requests).toBe(1);
  });

  it("sends a slow delivery once, although it outlives the reclaim time", async () => {
    respond.delayMs = 900;
    const queue = await startWorker();
    await queue.enqueueOutbound(job());
    await sleep(2200);
    expect(requests).toBe(1);
  });

  it("does not send again what was already delivered", async () => {
    const queue = await startWorker();
    await queue.enqueueOutbound(job());
    await sleep(800);
    await queue.enqueueOutbound(job());
    await sleep(800);
    expect(requests).toBe(1);
  });

  it("queues a repeated handoff only once", async () => {
    const queue = await connect("worker-a");
    const jobs = [job(), job({ jobId: "activity-1::other", targetInbox: `${inbox}2` })];
    expect(await queue.enqueueOutboundOnce(jobs)).toEqual({ enqueued: 2, duplicates: 0 });
    expect(await queue.enqueueOutboundOnce([...jobs, jobs[0]!])).toEqual({ enqueued: 0, duplicates: 3 });
    expect(await queue.getStreamLength("outbound")).toBe(2);
  });
});
