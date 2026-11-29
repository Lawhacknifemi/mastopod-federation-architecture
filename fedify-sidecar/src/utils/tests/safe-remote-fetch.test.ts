/** A URL chosen by a stranger must not reach this machine or its network. */
import { createServer, type Server } from "node:http";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { fetchRemoteDocument, isPublicAddress, publicOnlyLookup, refusalFor } from "../safe-remote-fetch.js";

describe("safe remote fetch", () => {
  let server: Server;
  let port: number;
  let connections = 0;
  const previous = process.env["ALLOW_PRIVATE_KEY_FETCH"];
  const options = { userAgent: "test", timeoutMs: 1000 };

  beforeAll(async () => {
    server = createServer((req, res) => {
      if (req.url === "/moved") {
        res.writeHead(302, { location: "/doc" }).end();
        return;
      }
      res.writeHead(200, { "content-type": "application/activity+json" }).end('{"id":"here"}');
    });
    server.on("connection", () => {
      connections += 1;
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    port = (server.address() as { port: number }).port;
  });
  afterAll(() => {
    server.close();
  });
  beforeEach(() => {
    connections = 0;
    delete process.env["ALLOW_PRIVATE_KEY_FETCH"];
  });
  afterEach(() => {
    if (previous === undefined) delete process.env["ALLOW_PRIVATE_KEY_FETCH"];
    else process.env["ALLOW_PRIVATE_KEY_FETCH"] = previous;
  });

  it("tells public addresses from local and reserved ones", () => {
    for (const address of [
      "127.0.0.1", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.1", "169.254.169.254", "100.64.0.1",
      "0.0.0.0", "224.0.0.1", "::1", "::", "fc00::1", "fd12::1", "fe80::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
      "64:ff9b::7f00:1", "2002:7f00:1::", "not-an-address",
    ]) {
      expect(isPublicAddress(address), address).toBe(false);
    }
    for (const address of ["8.8.8.8", "93.184.216.34", "172.32.0.1", "2606:4700:4700::1111", "::ffff:8.8.8.8"]) {
      expect(isPublicAddress(address), address).toBe(true);
    }
  });

  it("refuses anything but HTTPS to a public address, however the address is written", () => {
    for (const url of [
      "http://remote.example/actor", "ftp://remote.example/actor", "https://user:pw@remote.example/actor",
      "https://127.0.0.1/", "https://127.1/", "https://2130706433/", "https://0x7f000001/", "https://[::1]/",
      "https://[::ffff:127.0.0.1]/", "https://169.254.169.254/latest", "not a url",
    ]) {
      expect(refusalFor(url), url).toBeDefined();
    }
    expect(refusalFor("https://remote.example/actor")).toBeUndefined();
    expect(refusalFor("https://93.184.216.34/actor")).toBeUndefined();
  });

  it("refuses a name that resolves to a local address", async () => {
    const error = await new Promise<Error | null>((resolve) =>
      publicOnlyLookup("localhost", { all: true }, (failure) => resolve(failure)),
    );
    expect(error?.message).toMatch(/public address/);
  });

  it("never connects to this machine, by address or by name", async () => {
    expect(await fetchRemoteDocument(`http://127.0.0.1:${port}/doc`, options)).toMatchObject({ document: null });
    await expect(fetchRemoteDocument(`https://localhost:${port}/doc`, options)).rejects.toThrow();
    expect(connections).toBe(0);
  });

  it("fetches local documents only when development explicitly allows it, and follows no redirect", async () => {
    process.env["ALLOW_PRIVATE_KEY_FETCH"] = "true";
    expect(await fetchRemoteDocument(`http://127.0.0.1:${port}/doc`, options)).toEqual({ document: { id: "here" } });
    expect(await fetchRemoteDocument(`http://127.0.0.1:${port}/moved`, options)).toEqual({
      document: null,
      reason: "HTTP 302",
    });
  });
});
