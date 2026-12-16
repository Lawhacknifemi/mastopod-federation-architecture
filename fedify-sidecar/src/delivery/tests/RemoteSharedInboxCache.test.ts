vi.mock("../../utils/logger.js", () => {
  const noop = () => {};
  const logger = { info: noop, warn: noop, error: noop, debug: noop };
  return { logger, default: logger };
});

import { describe, expect, it, vi } from "vitest";
import { extractSharedInbox } from "../RemoteSharedInboxCache.js";

const ACTOR = "https://social.example/users/alice";
const SHARED = "https://social.example/inbox";

describe("extractSharedInbox", () => {
  it("reads endpoints.sharedInbox, where ActivityPub puts it", () => {
    expect(extractSharedInbox({ endpoints: { sharedInbox: SHARED } }, ACTOR)).toBe(SHARED);
  });

  it("accepts a top-level sharedInbox, preferring the nested one", () => {
    expect(extractSharedInbox({ sharedInbox: SHARED }, ACTOR)).toBe(SHARED);
    expect(
      extractSharedInbox(
        { sharedInbox: "https://social.example/other", endpoints: { sharedInbox: SHARED } },
        ACTOR,
      ),
    ).toBe(SHARED);
  });

  it.each([
    ["another host", "https://attacker.example/inbox"],
    ["another port", "https://social.example:8443/inbox"],
    ["plain http", "http://social.example/inbox"],
    ["embedded credentials", "https://user:pw@social.example/inbox"],
    ["not a URL", "inbox"],
    ["empty", " "],
  ])("rejects %s", (_label, sharedInbox) => {
    expect(extractSharedInbox({ endpoints: { sharedInbox } }, ACTOR)).toBeNull();
  });

  it("returns null when there is none", () => {
    expect(extractSharedInbox({}, ACTOR)).toBeNull();
    expect(extractSharedInbox({ endpoints: [] }, ACTOR)).toBeNull();
  });
});
