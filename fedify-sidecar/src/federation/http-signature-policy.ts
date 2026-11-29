/**
 * What an incoming HTTP signature has to prove before anything in the request is believed:
 *
 *   - it covers the request line, the host, the date and, for a request with a body, its digest;
 *   - it was made for this server, recently, over this body;
 *   - the key belongs to the actor it is attributed to (see confirmKeyOwner).
 */
import { createHash, createVerify } from "node:crypto";

const DEFAULT_MAX_AGE_SECONDS = 12 * 60 * 60;
const METHODS_WITH_BODY = new Set(["POST", "PUT", "PATCH"]);

export interface SignedRequest {
  method: string;
  /** The request target: path and query. */
  path: string;
  headers: Record<string, string | string[] | undefined>;
  body?: string | Buffer | undefined;
  /** When the request arrived (default: now). Queued requests are judged by their arrival. */
  receivedAt?: number;
  /** Host names this server answers to. INBOUND_ACCEPTED_HOSTS adds more; none at all skips the check. */
  acceptedHosts?: ReadonlyArray<string | undefined>;
}

export type SignatureCheck =
  | { ok: true; keyId: string; signature: string; signingString: string }
  | { ok: false; error: string };

const hostName = (host: string) => host.trim().toLowerCase().replace(/:\d+$/, "");

function parseSignatureHeader(header: string): Record<string, string> {
  const params: Record<string, string> = {};
  for (const [, name, value] of header.matchAll(/(\w+)="([^"]*)"/g)) {
    // A repeated parameter could be read differently by different parsers.
    if (name! in params) return {};
    params[name!] = value!;
  }
  return params;
}

/** Everything that can be judged without the signer's key. */
export function checkSignedRequest(request: SignedRequest): SignatureCheck {
  const refuse = (error: string): SignatureCheck => ({ ok: false, error });
  const header = (name: string) => {
    const value = request.headers[name];
    return Array.isArray(value) ? value.join(", ") : value;
  };

  const raw = header("signature");
  if (!raw) return refuse("Missing Signature header");
  const { keyId, signature, headers: signed } = parseSignatureHeader(raw);
  if (!keyId || !signature || !signed) return refuse("Invalid Signature header format");

  const method = request.method.toUpperCase();
  const covered = signed.trim().toLowerCase().split(/\s+/);
  const required = ["(request-target)", "host", "date", ...(METHODS_WITH_BODY.has(method) ? ["digest"] : [])];
  const missing = required.filter((name) => !covered.includes(name));
  if (missing.length > 0) return refuse(`Signature does not cover: ${missing.join(", ")}`);

  const lines: string[] = [];
  for (const name of covered) {
    if (name === "(request-target)") {
      lines.push(`(request-target): ${method.toLowerCase()} ${request.path}`);
      continue;
    }
    const value = header(name);
    if (value === undefined) return refuse(`Signed header is missing from the request: ${name}`);
    lines.push(`${name}: ${value}`);
  }

  const accepted = [
    ...(request.acceptedHosts ?? []),
    ...(process.env["INBOUND_ACCEPTED_HOSTS"] ?? "").split(","),
  ].flatMap((host) => (host?.trim() ? [hostName(host)] : []));
  if (accepted.length > 0 && !accepted.includes(hostName(header("host")!))) {
    return refuse("Request was signed for another host");
  }

  const maxAgeMs =
    (Number(process.env["INBOUND_SIGNATURE_MAX_AGE_SECONDS"]) || DEFAULT_MAX_AGE_SECONDS) * 1000;
  const signedAt = Date.parse(header("date")!);
  if (!(Math.abs((request.receivedAt ?? Date.now()) - signedAt) <= maxAgeMs)) {
    return refuse("Signature date is too old, too far ahead, or unreadable");
  }

  const digest = header("digest");
  if (digest !== undefined || covered.includes("digest")) {
    const expected = createHash("sha256").update(request.body ?? "").digest("base64");
    const sha256 = (digest ?? "").split(",").map((part) => /^\s*sha-256=(.+?)\s*$/i.exec(part)?.[1]);
    if (!sha256.includes(expected)) return refuse("Digest mismatch");
  }

  return { ok: true, keyId, signature, signingString: lines.join("\n") };
}

export function signatureMatches(publicKeyPem: string, signingString: string, signature: string): boolean {
  try {
    return createVerify("RSA-SHA256").update(signingString).verify(publicKeyPem, signature, "base64");
  } catch {
    return false;
  }
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  !!value && typeof value === "object" && !Array.isArray(value);
const idOf = (document: Record<string, unknown>) => document["id"] ?? document["@id"];
const withoutFragment = (uri: string) => uri.split("#")[0]!;
const samePem = (a: string, b: string) => a.replace(/\s+/g, "") === b.replace(/\s+/g, "");

function publishesKey(document: Record<string, unknown>, pem: string): boolean {
  return [document["publicKey"]]
    .flat()
    .some((key) => isRecord(key) && typeof key["publicKeyPem"] === "string" && samePem(key["publicKeyPem"], pem));
}

/**
 * Whether `owner`, as named by a key document, really is the holder of the key: the key must live on
 * the owner's server, and the owner's own document, fetched from the owner's address, must publish it.
 * A key document alone can claim anything.
 */
export async function confirmKeyOwner(input: {
  keyId: string;
  keyDocument: Record<string, unknown>;
  publicKeyPem: string;
  owner: string;
  fetchDocument: (url: string) => Promise<unknown>;
}): Promise<boolean> {
  const { keyId, keyDocument, publicKeyPem, owner, fetchDocument } = input;
  try {
    if (new URL(keyId).origin !== new URL(owner).origin) return false;
  } catch {
    return false;
  }
  const ownerUrl = withoutFragment(owner);
  const document = ownerUrl === withoutFragment(keyId) ? keyDocument : await fetchDocument(ownerUrl);
  return isRecord(document) && idOf(document) === owner && publishesKey(document, publicKeyPem);
}
