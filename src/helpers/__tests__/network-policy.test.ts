import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { defaultNetworkPolicy, filterRelays, type NetworkPolicy, type NetworkUse } from "@/helpers/network-policy.ts";

const ONION = "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
const LOCAL_HOSTS = [
  "localhost",
  "localhost.",
  "relay.localhost",
  "nas",
  "nas.",
  "router",
  "printer.local",
  "printer.local.",
  "nas.internal",
  "router.home.arpa",
  "box.lan",
  "lan",
  "127.0.0.1",
  "127.1",
  "0.0.0.0",
  "10.0.0.1",
  "100.64.0.1",
  "169.254.1.1",
  "172.16.0.1",
  "172.31.255.255",
  "192.168.1.20",
  "198.18.0.1",
  "224.0.0.1",
  "255.255.255.255",
  "[::1]",
  "[::]",
  "[::ffff:127.0.0.1]",
  "[fc00::1]",
  "[fe80::1]",
  "[2001:0:4136:e378::1]", // Teredo
  "[2002:c0a8:101::1]", // 6to4 of 192.168.1.1
  "[64:ff9b::a00:1]", // NAT64 of 10.0.0.1
];
const PUBLIC_HOSTS = [
  "relay.example.com",
  ONION,
  "lantern.example",
  "example.com.",
  "[2606:4700::1111]",
  "8.8.8.8",
  "172.32.0.1",
  "100.128.0.1",
  "[2001:db8::1]",
  "[2002:808:808::1]", // 6to4 of 8.8.8.8
  "[64:ff9b::808:808]", // NAT64 of 8.8.8.8
];
const SCHEMES = ["ws", "wss", "http", "https"];
const USES: NetworkUse[] = ["relay", "media", "upload"];
const LAN_POLICY: NetworkPolicy = (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);

describe("defaultNetworkPolicy", () => {
  it("refuses every local and private address class for every scheme and use", () => {
    for (const scheme of SCHEMES) {
      for (const host of LOCAL_HOSTS) {
        for (const use of USES) {
          expect([scheme, host, use, defaultNetworkPolicy(new URL(`${scheme}://${host}:8080/x`), use)])
            .toEqual([scheme, host, use, false]);
        }
      }
    }
  });

  it("allows public hosts, .onion names and public NAT64 or 6to4 addresses for every scheme and use", () => {
    for (const scheme of SCHEMES) {
      for (const host of PUBLIC_HOSTS) {
        for (const use of USES) {
          expect([scheme, host, use, defaultNetworkPolicy(new URL(`${scheme}://${host}/x`), use)])
            .toEqual([scheme, host, use, true]);
        }
      }
    }
  });

  it("can be wrapped to allow one LAN host", () => {
    expect(LAN_POLICY(new URL("ws://192.168.1.20:7777"), "relay")).toBe(true);
    expect(LAN_POLICY(new URL("http://192.168.1.20/blob"), "media")).toBe(true);
    expect(LAN_POLICY(new URL("ws://192.168.1.21:7777"), "relay")).toBe(false);
  });
});

describe("filterRelays", () => {
  it("regression pin: keeps ws:// wherever it keeps wss:// on public and .onion hosts, in order and form", () => {
    const relays = ["wss://relay.example.com", "ws://relay.example.com", `ws://${ONION}`, `wss://${ONION}:8080/nostr`];
    expect(filterRelays(relays)).toEqual(relays);
  });

  it("drops loopback, .local and private hosts for both schemes by default", () => {
    for (const scheme of ["ws", "wss"]) {
      const hosts = ["localhost:4869", "localhost.:4869", "127.0.0.1", "foo.localhost", "relay.local", "10.0.0.1"];
      expect(filterRelays(hosts.map((host) => `${scheme}://${host}`))).toEqual([]);
    }
  });

  it("keeps a LAN host an app policy allows, for both schemes", () => {
    expect(filterRelays(["ws://192.168.1.20:4869", "wss://192.168.1.20", "ws://192.168.1.21"], LAN_POLICY))
      .toEqual(["ws://192.168.1.20:4869", "wss://192.168.1.20"]);
  });

  it("drops non-WebSocket schemes and non-URLs even when the policy allows every host", () => {
    const entries = ["http://relay.example.com", "https://relay.example.com", "javascript:alert(1)", "not-a-url", 42];
    expect(filterRelays(entries, () => true)).toEqual([]);
  });

  it("treats a throwing policy as a refusal", () => {
    expect(filterRelays(["wss://relay.example.com"], () => {
      throw new Error("boom");
    })).toEqual([]);
  });
});
