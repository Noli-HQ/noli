// oxlint-disable effecttsgo/node-builtin-import -- Plain address checks and one lookup, used by SOCKS proxies that run outside Effect.
/** Which addresses are on the public internet, for anything that dials on behalf of a page or peer. */
import * as NodeDnsPromises from "node:dns/promises";
import * as NodeNet from "node:net";
import * as NodeTimersPromises from "node:timers/promises";

const LOOKUP_TIMEOUT_MS = 5_000;

// The IANA special-purpose ranges that are not globally reachable. An IPv6 address must also be
// in global unicast (2000::/3), which leaves out every form that embeds an IPv4 address. Two
// lists, because a list checks an IPv4 address against its IPv4-mapped IPv6 rules too.
const notGlobalV4 = new NodeNet.BlockList();
for (const [network, prefix] of [
  ["0.0.0.0", 8],
  ["10.0.0.0", 8],
  ["100.64.0.0", 10],
  ["127.0.0.0", 8],
  ["169.254.0.0", 16],
  ["172.16.0.0", 12],
  ["192.0.0.0", 24],
  ["192.0.2.0", 24],
  ["192.88.99.0", 24],
  ["192.168.0.0", 16],
  ["198.18.0.0", 15],
  ["198.51.100.0", 24],
  ["203.0.113.0", 24],
  ["224.0.0.0", 4],
  ["240.0.0.0", 4],
] as const) {
  notGlobalV4.addSubnet(network, prefix, "ipv4");
}
const globalUnicastV6 = new NodeNet.BlockList();
globalUnicastV6.addSubnet("2000::", 3, "ipv6");
const notGlobalV6 = new NodeNet.BlockList();
for (const [network, prefix] of [
  ["2001::", 23],
  ["2001:db8::", 32],
  ["2002::", 16],
  ["3fff::", 20],
] as const) {
  notGlobalV6.addSubnet(network, prefix, "ipv6");
}

export const isGloballyRoutable = (address: string): boolean => {
  const family = NodeNet.isIP(address);
  if (family === 4) return !notGlobalV4.check(address, "ipv4");
  return (
    family === 6 && globalUnicastV6.check(address, "ipv6") && !notGlobalV6.check(address, "ipv6")
  );
};

/**
 * The address to dial for `host`, or null when any of its addresses is not public. Dial what this
 * returns, never the name again: a second lookup could answer with a private address. Rejects when
 * the name does not resolve in time.
 */
export const resolvePublicAddress = async (host: string): Promise<string | null> => {
  if (NodeNet.isIP(host) !== 0) return isGloballyRoutable(host) ? host : null;
  if (host === "localhost" || host.endsWith(".localhost")) return null;
  const answered = new AbortController();
  // A stalled resolver would otherwise hold its connection for as long as it likes.
  const late = NodeTimersPromises.setTimeout(LOOKUP_TIMEOUT_MS, undefined, {
    signal: answered.signal,
    ref: false,
  }).then(() => {
    throw new Error(`Looking up ${host} took too long.`);
  });
  try {
    const addresses = await Promise.race([NodeDnsPromises.lookup(host, { all: true }), late]);
    return addresses.length > 0 && addresses.every(({ address }) => isGloballyRoutable(address))
      ? addresses[0]!.address
      : null;
  } finally {
    answered.abort();
    late.catch(() => undefined);
  }
};
