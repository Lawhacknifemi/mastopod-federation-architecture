/**
 * Fetching a URL that a stranger chose (an actor or key document named in a signature).
 *
 * Only HTTPS, only public addresses, no redirects, so that a request cannot be used to make the
 * sidecar reach services on its own machine or network. The address is checked at the moment of
 * connecting, so a name that changes its answer in between gains nothing.
 *
 * ALLOW_PRIVATE_KEY_FETCH=true lifts the restriction (plain HTTP and private addresses) for local
 * development and tests. Never set it where outsiders can reach the sidecar.
 */
import { lookup } from "node:dns";
import { BlockList, isIP, type LookupFunction } from "node:net";
import { Agent, request } from "undici";

const NOT_PUBLIC = new BlockList();
for (const [network, prefix] of [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8], ["169.254.0.0", 16],
  ["172.16.0.0", 12], ["192.0.0.0", 24], ["192.0.2.0", 24], ["192.88.99.0", 24], ["192.168.0.0", 16],
  ["198.18.0.0", 15], ["198.51.100.0", 24], ["203.0.113.0", 24], ["224.0.0.0", 4], ["240.0.0.0", 4],
] as const) {
  NOT_PUBLIC.addSubnet(network, prefix, "ipv4");
}
// IPv4-mapped addresses (::ffff:a.b.c.d) are matched against the IPv4 rules by BlockList itself.
for (const [network, prefix] of [
  ["::", 96], ["64:ff9b::", 96], ["100::", 64], ["2001:db8::", 32], ["2002::", 16],
  ["fc00::", 7], ["fe80::", 10], ["ff00::", 8],
] as const) {
  NOT_PUBLIC.addSubnet(network, prefix, "ipv6");
}

export function isPublicAddress(address: string): boolean {
  const version = isIP(address);
  return version !== 0 && !NOT_PUBLIC.check(address, version === 4 ? "ipv4" : "ipv6");
}

const privateFetchAllowed = () => process.env["ALLOW_PRIVATE_KEY_FETCH"] === "true";

/** Why this URL may not be fetched, judged before connecting; undefined if it may be tried. */
export function refusalFor(url: string): string | undefined {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return "not a URL";
  }
  if (parsed.username || parsed.password) return "URL carries credentials";
  if (privateFetchAllowed()) {
    return parsed.protocol === "https:" || parsed.protocol === "http:" ? undefined : "not an HTTP URL";
  }
  if (parsed.protocol !== "https:") return "not an HTTPS URL";
  const host = parsed.hostname.replace(/^\[|\]$/g, "");
  if (isIP(host) && !isPublicAddress(host)) return "not a public address";
  return undefined;
}

export const publicOnlyLookup: LookupFunction = (hostname, options, callback) => {
  lookup(hostname, { ...options, all: true }, (error, addresses) => {
    if (error) return callback(error, "", 4);
    if (addresses.length === 0 || !addresses.every((entry) => isPublicAddress(entry.address))) {
      return callback(new Error(`${hostname} does not resolve to a public address`), "", 4);
    }
    if (options.all) return callback(null, addresses);
    callback(null, addresses[0]!.address, addresses[0]!.family);
  });
};

let publicOnlyAgent: Agent | undefined;

/** The JSON document at `url`, or null if it may not be fetched or is not served. */
export async function fetchRemoteDocument(
  url: string,
  options: { userAgent: string; timeoutMs: number },
): Promise<{ document: Record<string, unknown> } | { document: null; reason: string }> {
  const refusal = refusalFor(url);
  if (refusal) return { document: null, reason: refusal };

  const dispatcher = privateFetchAllowed()
    ? undefined
    : (publicOnlyAgent ??= new Agent({ connect: { lookup: publicOnlyLookup } }));
  const response = await request(url, {
    method: "GET",
    headers: {
      accept: "application/activity+json, application/ld+json",
      "user-agent": options.userAgent,
    },
    bodyTimeout: options.timeoutMs,
    headersTimeout: options.timeoutMs,
    ...(dispatcher ? { dispatcher } : {}),
  });

  if (response.statusCode < 200 || response.statusCode >= 300) {
    await response.body.text();
    return { document: null, reason: `HTTP ${response.statusCode}` };
  }
  return { document: (await response.body.json()) as Record<string, unknown> };
}
