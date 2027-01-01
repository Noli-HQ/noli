import { expect, it } from "@effect/vitest";
import { friendInviteUrl, parseFriendInvite, waitingSuggestions } from "./friends.ts";

const invite = {
  address: "example.demo.ts.net",
  name: "Ada",
  title: "Review #42 & next steps + résumé",
  secret: "a".repeat(32),
};
const url = friendInviteUrl(invite);

it("keeps the invitation in the fragment for both the landing page and the desktop app", () => {
  expect(url.split("#")[0]).toBe("https://example.demo.ts.net/join");
  expect(parseFriendInvite(url)).toEqual(invite);
  expect(
    parseFriendInvite("noli://join#address=" + invite.address + "&" + url.split("#")[1]),
  ).toEqual(invite);
  expect(
    parseFriendInvite("noli-canary://join#address=" + invite.address + "&" + url.split("#")[1]),
  ).toEqual(invite);
  expect(
    parseFriendInvite("noli-other://join#address=" + invite.address + "&" + url.split("#")[1]),
  ).toBeNull();
});

it("accepts only a complete invitation to a public address", () => {
  for (const invalid of [
    url.split("#")[0]!,
    url.replace("https:", "http:"),
    url.replace(".demo.ts.net", ".internal"),
    url.replace("example.demo.ts.net", "127.0.0.1"),
    url.replace("example.demo.ts.net", "localhost"),
    url.replace("/join#", "/join?"),
    url.replace("/join#", ":8443/join#"),
    url.replace(invite.secret, "short"),
    url.replace(invite.name, "Ada%0A"),
  ])
    expect(parseFriendInvite(invalid)).toBeNull();
});

it("accepts an invitation to a custom domain", () => {
  const custom = { ...invite, address: "share.demo.dev" };
  expect(parseFriendInvite(friendInviteUrl(custom))).toEqual(custom);
});

it("keeps known waiting counts and flags missing or stale reports before a stop", () => {
  expect(waitingSuggestions([{ waiting: 1 }, { waiting: 2, waitingStale: true }])).toEqual({
    count: 3,
    uncertain: true,
  });
  expect(waitingSuggestions([{}])).toEqual({ count: 0, uncertain: true });
  expect(waitingSuggestions([{ waiting: 0 }])).toEqual({ count: 0, uncertain: false });
});
