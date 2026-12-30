import {
  isLocalLoopbackHost,
  isSharedAddressSpaceHost,
  normalizeHostname,
} from "./hostClassification.ts";

export const OFFICIAL_TAILSCALE_CONTROL_ORIGIN = "https://controlplane.tailscale.com";
const OFFICIAL_TAILSCALE_LOGIN_ORIGIN = "https://login.tailscale.com";

const parseIpv4Parts = (host: string): readonly number[] | null => {
  const parts = host.split(".");
  if (parts.length !== 4) return null;
  const nums = parts.map((part) => (/^\d{1,3}$/u.test(part) ? Number(part) : Number.NaN));
  return nums.every((n) => Number.isInteger(n) && n >= 0 && n <= 255) ? nums : null;
};

const parseIpv4MappedIpv6Parts = (host: string): readonly number[] | null => {
  if (!host.startsWith("::ffff:")) return null;
  const suffix = host.slice("::ffff:".length);
  const dotted = parseIpv4Parts(suffix);
  if (dotted) return dotted;
  const hextets = suffix.split(":");
  if (hextets.length !== 2 || hextets.some((part) => !/^[\da-f]{1,4}$/u.test(part))) return null;
  const high = Number.parseInt(hextets[0]!, 16);
  const low = Number.parseInt(hextets[1]!, 16);
  return [high >>> 8, high & 0xff, low >>> 8, low & 0xff];
};

const parseIpv6FirstHextet = (host: string): number | null => {
  if (!host.includes(":")) return null;
  const token = host.split(":", 1)[0] ?? "";
  if (token === "") return 0;
  return /^[\da-f]{1,4}$/u.test(token) ? Number.parseInt(token, 16) : null;
};

const isDisallowedControlIpv4 = (parts: readonly number[]): boolean =>
  parts[0] === 0 || // 0.0.0.0/8 unspecified
  parts[0] === 127 || // 127.0.0.0/8 loopback
  (parts[0] === 169 && parts[1] === 254) || // 169.254.0.0/16 link-local
  (parts[0] === 100 && parts[1]! >= 64 && parts[1]! <= 127) || // 100.64.0.0/10 CGNAT
  parts[0]! >= 224; // 224.0.0.0/4 multicast + reserved

const isDisallowedControlHost = (hostname: string): boolean => {
  const normalized = normalizeHostname(hostname);
  if (
    normalized === "" ||
    normalized === "::" ||
    normalized === "0.0.0.0" ||
    isLocalLoopbackHost(normalized) ||
    normalized.endsWith(".localhost") ||
    isSharedAddressSpaceHost(normalized)
  ) {
    return true;
  }
  const ipv4 = parseIpv4Parts(normalized) ?? parseIpv4MappedIpv6Parts(normalized);
  if (ipv4) return isDisallowedControlIpv4(ipv4);
  if (normalized.includes(":")) {
    const first = parseIpv6FirstHextet(normalized);
    if (first === null) return true;
    // Reject IPv6 link-local (fe80::/10) and multicast (ff00::/8).
    if ((first & 0xffc0) === 0xfe80 || (first & 0xff00) === 0xff00) return true;
    // Reject full-zero unspecified forms like 0:0:0:0:0:0:0:0.
    if (normalized.split(":").every((part) => part === "" || /^0+$/u.test(part))) return true;
    // Reject alternate loopback spellings like 0:0:0:0:0:0:0:1.
    const groups = normalized.split(":");
    if (
      groups.length === 8 &&
      groups.slice(0, 7).every((part) => /^0+$/u.test(part)) &&
      /^0*1$/u.test(groups[7]!)
    ) {
      return true;
    }
  }
  return false;
};

/**
 * Canonicalizes a control server URL to match `noli-mesh-core`'s `normalizeControlURL`:
 * official Tailscale or empty -> `""`, valid non-local HTTPS origin -> `url.origin`, else `null`.
 */
export function normalizeMeshControlUrl(raw: string): string | null {
  const trimmed = raw.trim();
  if (trimmed === "") return "";
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (
    parsed.protocol !== "https:" ||
    parsed.username !== "" ||
    parsed.password !== "" ||
    parsed.search !== "" ||
    parsed.hash !== "" ||
    (parsed.pathname !== "" && parsed.pathname !== "/") ||
    parsed.hostname === ""
  ) {
    return null;
  }
  if (isDisallowedControlHost(parsed.hostname)) {
    return null;
  }
  // WHATWG URL.origin lowercases the hostname and strips default :443 for https:.
  if (parsed.origin === OFFICIAL_TAILSCALE_CONTROL_ORIGIN) {
    return "";
  }
  return parsed.origin;
}

/**
 * Verifies that a helper-reported `authUrl` belongs strictly to the configured control server's
 * origin (or Tailscale's official login/controlplane origins when `controlUrl === ""`).
 */
export function isSafeMeshAuthUrl(authUrl: string, controlUrl: string): boolean {
  const canonicalControl = normalizeMeshControlUrl(controlUrl);
  if (canonicalControl === null) return false;
  let parsed: URL;
  try {
    parsed = new URL(authUrl);
  } catch {
    return false;
  }
  if (parsed.protocol !== "https:" || parsed.username !== "" || parsed.password !== "") {
    return false;
  }
  if (canonicalControl === "") {
    return (
      parsed.origin === OFFICIAL_TAILSCALE_LOGIN_ORIGIN ||
      parsed.origin === OFFICIAL_TAILSCALE_CONTROL_ORIGIN
    );
  }
  return parsed.origin === canonicalControl;
}
