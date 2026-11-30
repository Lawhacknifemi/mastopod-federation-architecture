/** Incoming activities are attributed to an actor only when that actor really signed this request. */
vi.mock("../../utils/logger.js", () => {
  const noop = () => {};
  const logger = { info: noop, warn: noop, error: noop, debug: noop };
  return { logger, default: logger };
});

import { createHash, createSign, generateKeyPairSync } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import { createInboundEnvelope, type InboundEnvelope } from "../../queue/sidecar-redis-queue.js";
import { InboundWorker } from "../inbound-worker.js";

class TestInboundWorker extends InboundWorker {
  async run(messageId: string, envelope: InboundEnvelope): Promise<void> {
    return this.processEnvelope(messageId, envelope);
  }
}

const keys = () =>
  generateKeyPairSync("rsa", {
    modulusLength: 2048,
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  });
const alice = keys();
const mallory = keys();

const ALICE = "https://remote.example/users/alice";
const MALLORY = "https://attacker.example/users/mallory";
const actor = (id: string, publicKeyPem: string) => ({
  id,
  type: "Person",
  inbox: `${id}/inbox`,
  publicKey: { id: `${id}#main-key`, owner: id, publicKeyPem },
});

interface Attempt {
  keyId?: string;
  signer?: string;
  actor?: string;
  covered?: string[];
  signedHost?: string;
  /** The address the sender used, when it is renamed before delivery. */
  sentTo?: string;
  date?: Date;
  /** Sent in place of the signed body. */
  sentBody?: string;
  documents?: Record<string, unknown>;
}

/** Deliver one signed request; report whom it was forwarded as, or why it was refused. */
async function deliver(attempt: Attempt = {}) {
  const sender = attempt.actor ?? ALICE;
  const body = JSON.stringify({
    id: "https://remote.example/activities/1",
    type: "Delete",
    actor: sender,
    object: sender,
    to: ["https://pod.example/bob"],
  });
  const sent = attempt.sentBody ?? body;
  const covered = attempt.covered ?? ["(request-target)", "host", "date", "digest"];
  const headers: Record<string, string> = {
    host: attempt.signedHost ?? "pod.example",
    date: (attempt.date ?? new Date()).toUTCString(),
    // Always the digest of what was signed, so a swapped body no longer matches it.
    digest: `SHA-256=${createHash("sha256").update(body).digest("base64")}`,
  };
  const text = covered
    .map((name) =>
      name === "(request-target)" ? `(request-target): post ${attempt.sentTo ?? "/bob/inbox"}` : `${name}: ${headers[name]}`,
    )
    .join("\n");
  const signature = createSign("RSA-SHA256").update(text).sign(attempt.signer ?? alice.privateKey, "base64");
  headers["signature"] = `keyId="${attempt.keyId ?? `${ALICE}#main-key`}",headers="${covered.join(" ")}",signature="${signature}"`;

  const documents: Record<string, unknown> = {
    [ALICE]: actor(ALICE, alice.publicKey),
    [MALLORY]: actor(MALLORY, mallory.publicKey),
    ...attempt.documents,
  };
  const forwarded: string[] = [];
  const refused: string[] = [];
  const queue = {
    ack: vi.fn(async () => {}),
    moveToDlq: vi.fn(async (_type: string, _envelope: unknown, reason: string) => {
      refused.push(reason);
    }),
    isDomainBlocked: vi.fn(async () => false),
    getCachedActorDoc: vi.fn(async (url: string) => documents[url] ?? { id: url }),
  };
  const worker = new TestInboundWorker(queue as never, { publishToStream2: async () => {}, publishTombstone: async () => {} } as never, {
    concurrency: 1,
    activityPodsUrl: "http://127.0.0.1:1",
    activityPodsToken: "test",
    requestTimeoutMs: 500,
    userAgent: "test",
    fedifyRuntimeIntegrationEnabled: false,
    domain: "pod.example",
    activityPodsBridge: {
      forwardInboundActivity: async (_request: unknown, _activity: unknown, verified: string) => {
        forwarded.push(verified);
      },
    } as never,
  });
  await worker.run(
    "msg-1",
    createInboundEnvelope({
      method: "POST",
      path: "/bob/inbox",
      ...(attempt.sentTo ? { signedPath: attempt.sentTo } : {}),
      headers,
      body: sent,
      remoteIp: "203.0.113.9",
    }),
  );
  return { forwarded, refused: refused.join("; ") };
}

describe("InboundWorker signatures", () => {
  it("forwards a request the actor signed", async () => {
    expect((await deliver()).forwarded).toEqual([ALICE]);
  });

  it("accepts a key published as its own document, when the owner publishes it too", async () => {
    const keyId = `${ALICE}/main-key`;
    const result = await deliver({
      keyId,
      documents: { [keyId]: { id: keyId, owner: ALICE, publicKeyPem: alice.publicKey } },
    });
    expect(result.forwarded).toEqual([ALICE]);
  });

  it("checks the signature against the address the sender used, even if delivery renames it", async () => {
    expect((await deliver({ sentTo: "/sharedInbox" })).forwarded).toEqual([ALICE]);
  });

  const forgeries: Array<[string, Attempt, RegExp]> = [
    [
      "a key on another server claiming to belong to the actor",
      {
        keyId: "https://attacker.example/key",
        signer: mallory.privateKey,
        documents: {
          "https://attacker.example/key": { id: "https://attacker.example/key", owner: ALICE, publicKeyPem: mallory.publicKey },
        },
      },
      /does not belong/,
    ],
    [
      "a document on the actor's own server claiming a key the actor does not publish",
      {
        keyId: "https://remote.example/uploads/key",
        signer: mallory.privateKey,
        documents: {
          "https://remote.example/uploads/key": { owner: ALICE, publicKeyPem: mallory.publicKey },
        },
      },
      /does not belong/,
    ],
    [
      "a document elsewhere on the server posing as the actor",
      {
        keyId: "https://remote.example/uploads/fake",
        signer: mallory.privateKey,
        documents: { "https://remote.example/uploads/fake": actor(ALICE, mallory.publicKey) },
      },
      /does not belong/,
    ],
    [
      "one actor's key used for another actor's activity",
      { keyId: `${MALLORY}#main-key`, signer: mallory.privateKey },
      /actor mismatch/i,
    ],
    ["a signature that leaves the body uncovered", { covered: ["(request-target)", "host", "date"] }, /digest/],
    [
      "a body swapped after signing",
      { sentBody: JSON.stringify({ id: "https://remote.example/activities/2", type: "Delete", actor: ALICE, object: "x" }) },
      /Digest mismatch/,
    ],
    ["a request signed for another server", { signedHost: "other.example" }, /another host/],
    ["a request signed a year ago", { date: new Date(Date.now() - 365 * 864e5) }, /too old/],
    ["a signature made with the wrong key", { signer: mallory.privateKey }, /verification failed/],
  ];

  it.each(forgeries)("refuses %s", async (_name, attempt, reason) => {
    const result = await deliver(attempt);
    expect(result.forwarded).toEqual([]);
    expect(result.refused).toMatch(reason);
  });
});
