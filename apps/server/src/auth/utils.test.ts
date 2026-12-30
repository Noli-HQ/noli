import * as Option from "effect/Option";
import { describe, expect, it } from "vite-plus/test";

import type { MeshPeer } from "../mesh/MeshIngress.ts";
import {
  deriveAuthClientMetadata,
  isDirectRouteRequest,
  isDirectUploadEligible,
  isTailscalePeerRequest,
  resolveSessionCookieName,
} from "./utils.ts";

describe("deriveAuthClientMetadata", () => {
  it("records the peer's own address and never a forwarded one", () => {
    // Mesh is the only remote route; nothing in front of the server vouches for a client address.
    const loopback = deriveAuthClientMetadata({
      request: {
        headers: { "x-forwarded-for": "100.64.0.2" },
        source: { remoteAddress: "127.0.0.1" },
      } as never,
    });
    expect(loopback.ipAddress).toBe("127.0.0.1");

    const direct = deriveAuthClientMetadata({
      request: {
        headers: { "x-forwarded-for": "100.64.0.2" },
        source: { remoteAddress: "192.168.1.20" },
      } as never,
    });
    expect(direct.ipAddress).toBe("192.168.1.20");
  });
});

describe("isDirectRouteRequest", () => {
  it.each([
    { route: "this machine", peer: "127.0.0.1", headers: {}, direct: true },
    {
      route: "a tailnet peer",
      peer: "100.101.102.103",
      headers: {},
      direct: true,
      tailscalePeer: true,
    },
    {
      route: "a tailnet IPv6 peer",
      peer: "fd7a:115c:a1e0::1",
      headers: {},
      direct: true,
      tailscalePeer: true,
    },
    // The proxy's address is on the tailnet; the client behind it may not be.
    {
      route: "a proxy on another tailnet machine",
      peer: "100.101.102.103",
      headers: { "x-forwarded-for": "203.0.113.7" },
      direct: true,
    },
    {
      route: "a loopback proxy forwarding a tailnet address",
      peer: "127.0.0.1",
      headers: { "x-forwarded-for": "100.101.102.103" },
      direct: false,
    },
    // cloudflared reaches the server on loopback, so only its headers show the tunnel.
    {
      route: "a Noli Connect tunnel",
      peer: "127.0.0.1",
      headers: { "x-forwarded-for": "203.0.113.7", "cf-ray": "8f1-SJC" },
      direct: false,
    },
    {
      route: "a tunnel that hides the client address",
      peer: "127.0.0.1",
      headers: { "cf-ray": "8f1-SJC" },
      direct: false,
    },
    {
      route: "a public reverse proxy",
      peer: "127.0.0.1",
      headers: { "x-forwarded-for": "203.0.113.7" },
      direct: false,
    },
    {
      route: "a local proxy that only sets Forwarded",
      peer: "127.0.0.1",
      headers: { forwarded: "for=203.0.113.7" },
      direct: false,
    },
    { route: "a LAN peer", peer: "192.168.1.20", headers: {}, direct: true },
    {
      route: "a reverse proxy on the LAN",
      peer: "192.168.1.20",
      headers: { "x-forwarded-for": "203.0.113.7" },
      direct: false,
    },
    { route: "a public peer", peer: "203.0.113.7", headers: {}, direct: false },
  ])("$route is direct: $direct", ({ peer, headers, direct, tailscalePeer = false }) => {
    const request = { headers, source: { remoteAddress: peer } } as never;
    expect(isDirectRouteRequest(request)).toBe(direct);
    // Only a peer the server sees on Tailscale itself vouches for a name the client dialed.
    expect(isTailscalePeerRequest(request)).toBe(tailscalePeer);
  });
});

describe("isDirectUploadEligible", () => {
  const controllerId = "a".repeat(64);
  it.each<{
    readonly label: string;
    readonly peer: Option.Option<MeshPeer>;
    readonly headers: Record<string, string>;
    readonly remoteAddress?: string;
    readonly eligible: boolean;
  }>([
    {
      label: "paired MeshIngress direct peer without transport (IPC 8)",
      peer: Option.some({ controllerId, role: "control" }),
      headers: {},
      eligible: true,
    },
    {
      label: "paired MeshIngress forwarded upload lane with LAN transport",
      peer: Option.some({ controllerId, role: "control", forwarded: true, transport: "lan" }),
      headers: {},
      eligible: true,
    },
    {
      label: "paired MeshIngress forwarded upload lane with Tailscale transport",
      peer: Option.some({
        controllerId,
        role: "control",
        forwarded: true,
        transport: "tailscale",
      }),
      headers: {},
      eligible: true,
    },
    {
      label: "Cloudflare tunnel header refuses even on paired MeshIngress",
      peer: Option.some({ controllerId, role: "control", forwarded: true, transport: "lan" }),
      headers: { "cf-ray": "8f1-SJC" },
      eligible: false,
    },
    {
      label: "non-ingress loopback falls back to direct route check",
      peer: Option.none(),
      headers: {},
      remoteAddress: "127.0.0.1",
      eligible: true,
    },
    {
      label: "non-ingress Cloudflare loopback is refused",
      peer: Option.none(),
      headers: { "cf-ray": "8f1-SJC" },
      remoteAddress: "127.0.0.1",
      eligible: false,
    },
    {
      label: "non-ingress public peer is refused",
      peer: Option.none(),
      headers: {},
      remoteAddress: "203.0.113.7",
      eligible: false,
    },
  ])("$label -> $eligible", ({ peer, headers, remoteAddress, eligible }) => {
    const request = {
      headers,
      source: remoteAddress ? { remoteAddress } : {},
    } as never;
    expect(isDirectUploadEligible(request, peer)).toBe(eligible);
  });
});

describe("session cookie isolation", () => {
  it("isolates loopback web servers by port and server state", () => {
    const first = resolveSessionCookieName({
      mode: "web",
      port: 5775,
      instanceKey: "/tmp/noli-agent-one",
    });
    const second = resolveSessionCookieName({
      mode: "web",
      port: 5775,
      instanceKey: "/tmp/noli-agent-two",
    });

    expect(first).toMatch(/^noli_session_5775_[a-f0-9]{12}$/);
    expect(second).toMatch(/^noli_session_5775_[a-f0-9]{12}$/);
    expect(first).not.toBe(second);
  });
});
