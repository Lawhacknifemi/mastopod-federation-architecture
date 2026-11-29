/**
 * FEP-8fcf: Fastify route for the partial followers synchronization endpoint.
 *
 *   GET /users/:identifier/followers_synchronization
 *
 * The receiving instance calls this URL (from the `url` parameter of the
 * Collection-Synchronization header) when a digest mismatch is detected.
 * It must authenticate itself with an HTTP Signature.
 *
 * Response: ActivityStreams OrderedCollection containing the follower URIs
 * for the requesting instance.
 *
 * Authentication: We extract the requesting domain from the `keyId` field of
 * the HTTP `Signature` header.  Full cryptographic verification of the
 * signature is performed using the cached actor document store to resist
 * unauthenticated fishing for follower data.
 *
 * Spec: https://codeberg.org/fediverse/fep/src/branch/main/fep/8fcf/fep-8fcf.md
 */

import type { FastifyInstance, FastifyRequest, FastifyReply } from "fastify";
import type { FollowersSyncService } from "./FollowersSyncService.js";
import { logger } from "../../utils/logger.js";
import { fetchRemoteDocument } from "../../utils/safe-remote-fetch.js";
import { checkSignedRequest, signatureMatches } from "../http-signature-policy.js";

// ============================================================================
// Identifier validation (mirrors inbound-worker.ts)
// ============================================================================

/** Permitted characters for a local actor identifier. */
const IDENTIFIER_PATTERN = /^[a-zA-Z0-9._-]{1,128}$/;

// ============================================================================
// Requesting instance
// ============================================================================

function extractDomainFromKeyId(keyId: string): string | null {
  try {
    return new URL(keyId).hostname;
  } catch {
    return null;
  }
}

// ============================================================================
// Public key (signature rules: ../http-signature-policy.ts)
// ============================================================================

function extractPublicKeyPem(doc: Record<string, unknown>): string | null {
  // Key document (keyId pointed directly at a key object)
  const pk = doc["publicKey"];
  if (typeof pk === "object" && pk !== null) {
    const pem = (pk as Record<string, unknown>)["publicKeyPem"];
    if (typeof pem === "string") return pem;
  }
  // Actor document with embedded publicKey
  if (typeof doc["publicKeyPem"] === "string") return doc["publicKeyPem"];
  return null;
}

// ============================================================================
// Route handler
// ============================================================================

interface FollowersSyncRouteOptions {
  service: FollowersSyncService;
  domain: string;
  userAgent?: string;
  requestTimeoutMs?: number;
}

/**
 * Register `GET /users/:identifier/followers_synchronization` on the Fastify
 * instance.
 *
 * Must be registered BEFORE the Fedify catch-all route so it takes priority.
 */
export function registerFollowersSyncRoutes(
  app: FastifyInstance,
  opts: FollowersSyncRouteOptions,
): void {
  const userAgent = opts.userAgent ?? "Fedify-Sidecar/5.0 (ActivityPods)";
  const timeoutMs = opts.requestTimeoutMs ?? 10_000;

  app.get<{ Params: { identifier: string } }>(
    "/users/:identifier/followers_synchronization",
    async (req: FastifyRequest<{ Params: { identifier: string } }>, reply: FastifyReply) => {
      const { identifier } = req.params;

      // --- Input validation ---
      if (!IDENTIFIER_PATTERN.test(identifier)) {
        reply.status(400).send({ error: "Invalid actor identifier" });
        return;
      }

      // --- The signature must cover this request, for this host, recently ---
      const check = checkSignedRequest({
        method: "GET",
        path: req.url,
        headers: req.headers,
        acceptedHosts: [opts.domain],
      });
      if (!check.ok) {
        reply.status(401).send({ error: check.error });
        return;
      }
      const { keyId, signature, signingString } = check;

      // --- Fetch the actor/key document (a URL the caller chose: fetched safely) ---
      const fetched = await fetchRemoteDocument(keyId.split("#")[0]!, { userAgent, timeoutMs }).catch(() => null);
      if (!fetched?.document) {
        reply.status(401).send({ error: "Could not fetch signing key document" });
        return;
      }

      const publicKeyPem = extractPublicKeyPem(fetched.document);
      if (!publicKeyPem) {
        reply.status(401).send({ error: "No public key in key document" });
        return;
      }

      if (!signatureMatches(publicKeyPem, signingString, signature)) {
        reply.status(401).send({ error: "Signature verification failed" });
        return;
      }

      // --- Determine requesting domain from verified keyId ---
      const requestingDomain = extractDomainFromKeyId(keyId);
      if (!requestingDomain) {
        reply.status(400).send({ error: "Cannot determine requesting domain from keyId" });
        return;
      }

      // --- Fetch partial followers from ActivityPods ---
      let followers: string[];
      try {
        followers = await opts.service.getPartialFollowersCollection(
          identifier,
          requestingDomain,
        );
      } catch (err: any) {
        logger.error("[fep8fcf] followers_synchronization: error fetching partial collection", {
          identifier,
          requestingDomain,
          error: err.message,
        });
        reply.status(500).send({ error: "Internal server error" });
        return;
      }

      // --- Serialize as ActivityStreams OrderedCollection ---
      const collectionId = `https://${opts.domain}/users/${encodeURIComponent(identifier)}/followers_synchronization`;

      const collection = {
        "@context": "https://www.w3.org/ns/activitystreams",
        "type": "OrderedCollection",
        "id": collectionId,
        "totalItems": followers.length,
        "orderedItems": followers,
      };

      reply
        .status(200)
        .header("content-type", "application/activity+json")
        .send(collection);

      logger.debug("[fep8fcf] followers_synchronization served", {
        identifier,
        requestingDomain,
        followerCount: followers.length,
      });
    },
  );
}
