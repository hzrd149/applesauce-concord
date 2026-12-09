import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { defaultNetworkPolicy, type NetworkPolicy } from "@/helpers/network-policy.ts";

const ONION = "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
const LOCAL_HOSTS = [
  "localhost",
  "localhost.",
  "relay.localhost",
  "printer.local",
  "printer.local.",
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
];
const PUBLIC_HOSTS = ["relay.example.com", ONION, "8.8.8.8", "172.32.0.1", "100.128.0.1", "[2001:db8::1]"];
const SCHEMES = ["ws", "wss", "http", "https"];

describe("defaultNetworkPolicy", () => {
  it("refuses every local and private address class for every scheme and use", () => {
    for (const scheme of SCHEMES) {
      for (const host of LOCAL_HOSTS) {
        for (const use of ["relay", "media"] as const) {
          expect([scheme, host, use, defaultNetworkPolicy(new URL(`${scheme}://${host}:8080/x`), use)])
            .toEqual([scheme, host, use, false]);
        }
      }
    }
  });

  it("allows public hosts and .onion names for every scheme and use", () => {
    for (const scheme of SCHEMES) {
      for (const host of PUBLIC_HOSTS) {
        for (const use of ["relay", "media"] as const) {
          expect(defaultNetworkPolicy(new URL(`${scheme}://${host}/x`), use)).toBe(true);
        }
      }
    }
  });

  it("can be wrapped to allow one LAN host", () => {
    const policy: NetworkPolicy = (url, use) => url.hostname === "192.168.1.20" || defaultNetworkPolicy(url, use);
    expect(policy(new URL("ws://192.168.1.20:7777"), "relay")).toBe(true);
    expect(policy(new URL("http://192.168.1.20/blob"), "media")).toBe(true);
    expect(policy(new URL("ws://192.168.1.21:7777"), "relay")).toBe(false);
  });
});
