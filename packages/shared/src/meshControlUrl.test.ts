import { describe, expect, it } from "vite-plus/test";

import { isSafeMeshAuthUrl, normalizeMeshControlUrl } from "./meshControlUrl.ts";

describe("normalizeMeshControlUrl", () => {
  it("normalizes empty and official Tailscale URLs to empty string", () => {
    expect(normalizeMeshControlUrl("")).toBe("");
    expect(normalizeMeshControlUrl("   ")).toBe("");
    expect(normalizeMeshControlUrl("https://controlplane.tailscale.com")).toBe("");
    expect(normalizeMeshControlUrl("https://controlplane.tailscale.com:443/")).toBe("");
    expect(normalizeMeshControlUrl("https://CONTROLPLANE.TAILSCALE.COM/")).toBe("");
  });

  it("normalizes valid Headscale origins and strips default :443", () => {
    expect(normalizeMeshControlUrl("https://Headscale.Example.COM:443/")).toBe(
      "https://headscale.example.com",
    );
    expect(normalizeMeshControlUrl("https://headscale.example.com:8443")).toBe(
      "https://headscale.example.com:8443",
    );
    // Self-hosted LAN RFC 1918 Headscale servers are permitted.
    expect(normalizeMeshControlUrl("https://192.168.1.50:8443/")).toBe("https://192.168.1.50:8443");
    expect(normalizeMeshControlUrl("https://10.0.0.5/")).toBe("https://10.0.0.5");
  });

  it.each([
    "http://headscale.example.com",
    "https://user:pass@headscale.example.com",
    "https://headscale.example.com/path",
    "https://headscale.example.com/?a=1",
    "https://headscale.example.com/#frag",
    "https://localhost",
    "https://sub.localhost",
    "https://127.0.0.1",
    "https://[::1]",
    "https://0.0.0.0",
    "https://[::]",
    "https://169.254.169.254",
    "https://[fe80::1]",
    "https://224.0.0.1",
    "https://[ff02::1]",
    "https://100.64.0.1",
    "https://[::ffff:127.0.0.1]",
    "https://[::ffff:100.64.0.1]",
    "not a url",
  ])("rejects invalid or disallowed control URL %s", (raw) => {
    expect(normalizeMeshControlUrl(raw)).toBeNull();
  });
});

describe("isSafeMeshAuthUrl", () => {
  it("accepts only official Tailscale origins when controlUrl is empty", () => {
    expect(isSafeMeshAuthUrl("https://login.tailscale.com/a/123", "")).toBe(true);
    expect(isSafeMeshAuthUrl("https://controlplane.tailscale.com:443/a/123", "")).toBe(true);
    expect(isSafeMeshAuthUrl("https://evil.example.com/a/123", "")).toBe(false);
    expect(isSafeMeshAuthUrl("http://login.tailscale.com/a/123", "")).toBe(false);
    expect(isSafeMeshAuthUrl("https://user@login.tailscale.com/a/123", "")).toBe(false);
  });

  it("requires an exact HTTPS origin match for Headscale", () => {
    expect(
      isSafeMeshAuthUrl(
        "https://headscale.example.com/register/abc",
        "https://headscale.example.com:443/",
      ),
    ).toBe(true);
    expect(
      isSafeMeshAuthUrl(
        "https://headscale.example.com:8443/register/abc",
        "https://headscale.example.com:8443",
      ),
    ).toBe(true);
    expect(
      isSafeMeshAuthUrl("https://login.tailscale.com/a/123", "https://headscale.example.com"),
    ).toBe(false);
    expect(
      isSafeMeshAuthUrl(
        "https://headscale.example.com:8444/register/abc",
        "https://headscale.example.com:8443",
      ),
    ).toBe(false);
    expect(
      isSafeMeshAuthUrl("https://headscale.example.com/register/abc", "https://127.0.0.1"),
    ).toBe(false);
  });
});
