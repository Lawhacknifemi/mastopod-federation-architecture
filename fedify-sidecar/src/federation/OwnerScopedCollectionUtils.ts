import type { FastifyRequest } from "fastify";
import { request } from "undici";
import { logger } from "../utils/logger.js";
import { fetchRemoteDocument } from "../utils/safe-remote-fetch.js";
import { checkSignedRequest, signatureMatches } from "./http-signature-policy.js";

const INTERNAL_RETRYABLE_STATUS_CODES = new Set([408, 429, 502, 503, 504]);
const INTERNAL_MAX_ATTEMPTS = 3;
const INTERNAL_BASE_DELAY_MS = 100;
const INTERNAL_MAX_DELAY_MS = 750;

export const IDENTIFIER_PATTERN = /^[a-zA-Z0-9._-]{1,128}$/;

async function fetchActorDocumentForKey(
  keyId: string,
  userAgent: string,
  timeoutMs: number,
): Promise<Record<string, unknown> | null> {
  const fetchUrl = keyId.includes("#") ? keyId.split("#")[0]! : keyId;
  try {
    const response = await request(fetchUrl, {
      method: "GET",
      headers: {
        accept: "application/activity+json, application/ld+json",
        "user-agent": userAgent,
      },
      bodyTimeout: timeoutMs,
      headersTimeout: timeoutMs,
      maxRedirections: 3,
    });
    if (response.statusCode < 200 || response.statusCode >= 300) {
      await response.body.text();
      return null;
    }
    return await response.body.json() as Record<string, unknown>;
  } catch {
    return null;
  }
}

function extractPublicKeyPem(doc: Record<string, unknown>): string | null {
  const publicKey = doc["publicKey"];
  if (typeof publicKey === "object" && publicKey !== null) {
    const pem = (publicKey as Record<string, unknown>)["publicKeyPem"];
    if (typeof pem === "string") {
      return pem;
    }
  }
  return typeof doc["publicKeyPem"] === "string" ? doc["publicKeyPem"] : null;
}

function wait(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function nextBackoffDelayMs(attempt: number): number {
  return Math.min(INTERNAL_MAX_DELAY_MS, INTERNAL_BASE_DELAY_MS * 2 ** Math.max(0, attempt - 1));
}

function isRetryableInternalStatus(statusCode: number): boolean {
  return INTERNAL_RETRYABLE_STATUS_CODES.has(statusCode);
}

export async function verifyOwnerHttpSignature(
  req: FastifyRequest,
  identifier: string,
  domain: string,
  userAgent: string,
  timeoutMs: number,
  rawBody?: string | Buffer,
): Promise<{ status: number; error: string } | null> {
  const check = checkSignedRequest({
    method: req.method,
    path: req.url,
    headers: req.headers,
    body: rawBody,
    acceptedHosts: [domain],
  });
  if (!check.ok) {
    return { status: 401, error: check.error };
  }
  const { keyId, signature, signingString } = check;

  const expectedActorUri = `https://${domain}/users/${encodeURIComponent(identifier)}`;
  const keyIdBase = keyId.includes("#") ? keyId.split("#")[0]! : keyId;
  if (keyIdBase !== expectedActorUri) {
    return { status: 403, error: "Access denied: not the collection owner" };
  }

  const actorDoc = await fetchActorDocumentForKey(keyId, userAgent, timeoutMs);
  if (!actorDoc) {
    return { status: 401, error: "Could not fetch signing key document" };
  }

  const publicKeyPem = extractPublicKeyPem(actorDoc);
  if (!publicKeyPem) {
    return { status: 401, error: "No public key in key document" };
  }

  if (!signatureMatches(publicKeyPem, signingString, signature)) {
    return { status: 401, error: "Signature verification failed" };
  }

  return null;
}

/**
 * Verify an HTTP Signature from any valid AP actor (not just the collection
 * owner). Used for POST endpoints that accept messages from remote peers.
 * Returns the sender's base actor URI on success.
 */
export async function verifyAnyActorHttpSignature(
  req: FastifyRequest,
  rawBody: string | Buffer,
  userAgent: string,
  timeoutMs: number,
  domain: string,
): Promise<{ ok: false; status: number; error: string } | { ok: true; senderUri: string }> {
  const check = checkSignedRequest({
    method: "POST",
    path: req.url,
    headers: req.headers,
    body: rawBody,
    acceptedHosts: [domain],
  });
  if (!check.ok) {
    return { ok: false, status: 401, error: check.error };
  }
  const { keyId, signature, signingString } = check;

  const keyUrl = keyId.split("#")[0]!;
  const fetched = await fetchRemoteDocument(keyUrl, { userAgent, timeoutMs }).catch(() => null);
  if (!fetched?.document) {
    return { ok: false, status: 401, error: "Could not fetch signing key document" };
  }

  const publicKeyPem = extractPublicKeyPem(fetched.document);
  if (!publicKeyPem) {
    return { ok: false, status: 401, error: "No public key in key document" };
  }

  if (!signatureMatches(publicKeyPem, signingString, signature)) {
    return { ok: false, status: 401, error: "Signature verification failed" };
  }

  const senderUri = keyId.includes("#") ? keyId.split("#")[0]! : keyId;
  return { ok: true, senderUri };
}

/**
 * POST to an internal ActivityPods API endpoint with a JSON body.
 * Returns the HTTP status code and parsed response body.
 * Retries on transient server errors (5xx, 408, 429).
 */
export async function postInternalActivityPodsBody<T>(input: {
  label: string;
  url: string;
  identifier: string;
  activityPodsToken: string;
  timeoutMs: number;
  body: unknown;
}): Promise<{ statusCode: number; data: T | null }> {
  const serialized = JSON.stringify(input.body);

  for (let attempt = 1; attempt <= INTERNAL_MAX_ATTEMPTS; attempt += 1) {
    try {
      const response = await request(input.url, {
        method: "POST",
        headers: {
          authorization: `Bearer ${input.activityPodsToken}`,
          "content-type": "application/json",
          accept: "application/json",
        },
        body: serialized,
        bodyTimeout: input.timeoutMs,
        headersTimeout: input.timeoutMs,
      });

      const statusCode = response.statusCode;

      if (statusCode >= 200 && statusCode < 300) {
        const data = await response.body.json() as T;
        return { statusCode, data };
      }

      // Surface 4xx directly — these are not retryable
      if (statusCode >= 400 && statusCode < 500) {
        let data: T | null = null;
        try { data = await response.body.json() as T; } catch { await response.body.text().catch(() => {}); }
        return { statusCode, data };
      }

      await response.body.text().catch(() => {});
      const retryable = isRetryableInternalStatus(statusCode);
      if (!retryable || attempt === INTERNAL_MAX_ATTEMPTS) {
        logger.warn("[internal-post] ActivityPods returned unexpected status", {
          label: input.label,
          identifier: input.identifier,
          status: statusCode,
        });
        return { statusCode, data: null };
      }
    } catch (error: unknown) {
      if (attempt === INTERNAL_MAX_ATTEMPTS) {
        logger.warn("[internal-post] ActivityPods request failed", {
          label: input.label,
          identifier: input.identifier,
          error: error instanceof Error ? error.message : String(error),
        });
        return { statusCode: 503, data: null };
      }
    }

    await wait(nextBackoffDelayMs(attempt));
  }

  return { statusCode: 503, data: null };
}

export async function fetchInternalActivityPodsBody<T>(input: {
  label: string;
  url: string;
  identifier: string;
  activityPodsToken: string;
  timeoutMs: number;
}): Promise<T | null> {
  for (let attempt = 1; attempt <= INTERNAL_MAX_ATTEMPTS; attempt += 1) {
    try {
      const response = await request(input.url, {
        method: "GET",
        headers: {
          authorization: `Bearer ${input.activityPodsToken}`,
          accept: "application/json",
        },
        bodyTimeout: input.timeoutMs,
        headersTimeout: input.timeoutMs,
      });

      if (response.statusCode >= 200 && response.statusCode < 300) {
        return await response.body.json() as T;
      }

      if (response.statusCode === 404 || response.statusCode === 501) {
        await response.body.text();
        return null;
      }

      const retryable = isRetryableInternalStatus(response.statusCode);
      await response.body.text();
      if (!retryable || attempt === INTERNAL_MAX_ATTEMPTS) {
        logger.warn("[owner-collection] ActivityPods returned unexpected status", {
          label: input.label,
          identifier: input.identifier,
          status: response.statusCode,
        });
        return null;
      }
    } catch (error: unknown) {
      if (attempt === INTERNAL_MAX_ATTEMPTS) {
        logger.warn("[owner-collection] ActivityPods request failed", {
          label: input.label,
          identifier: input.identifier,
          error: error instanceof Error ? error.message : String(error),
        });
        return null;
      }
    }

    await wait(nextBackoffDelayMs(attempt));
  }

  return null;
}
