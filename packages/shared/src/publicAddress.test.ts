import { expect, it } from "vite-plus/test";

import { resolvePublicAddress } from "./publicAddress.ts";

it.each([
  ["8.8.8.8", "8.8.8.8"],
  ["2606:4700:4700::1111", "2606:4700:4700::1111"],
  ["127.0.0.1", null],
  ["192.168.1.1", null],
  ["169.254.169.254", null],
  ["100.64.0.1", null],
  ["::1", null],
  ["::ffff:127.0.0.1", null],
  ["fe80::1", null],
  ["localhost", null],
  ["preview.localhost", null],
  // Resolvers read these as 127.0.0.1.
  ["127.1", null],
  ["2130706433", null],
])("dials %s at %s", async (host, address) => {
  expect(await resolvePublicAddress(host)).toBe(address);
});
