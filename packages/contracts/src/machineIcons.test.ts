import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  knownMachineLook,
  machineBadgeOf,
  machineFallbackKind,
  machineIconOf,
  MachineIconId,
} from "./machineIcons.ts";

const detected = { icon: "thinkpad", badge: "fedora" };

describe("machine icons", () => {
  it("shows what was detected until something is chosen, and again once that is undone", () => {
    const automatic = { icon: null, badge: null, detected, detectedKind: "laptop" } as const;
    expect([machineIconOf(automatic), machineBadgeOf(automatic)]).toEqual(["thinkpad", "fedora"]);
    const chosen = { ...automatic, icon: "rack", badge: "debian" } as const;
    expect([machineIconOf(chosen), machineBadgeOf(chosen)]).toEqual(["rack", "debian"]);
    expect(machineBadgeOf({ ...automatic, badge: "none" })).toBeNull();
  });

  it("gives every icon a kind an older version can show", () => {
    expect(machineFallbackKind({ icon: "nas", detectedKind: "laptop" })).toBe("server");
    expect(machineFallbackKind({ icon: "cat", detectedKind: "laptop" })).toBe("laptop");
    expect(machineFallbackKind({ icon: "from-the-future", detectedKind: null })).toBe("server");
  });

  it("follows what is detected for an icon or badge this version lacks", () => {
    expect(machineIconOf({ icon: "from-the-future", detected })).toBe("thinkpad");
    expect(machineBadgeOf({ icon: "rack", badge: "from-the-future", detected })).toBe("fedora");
    expect(machineBadgeOf({ icon: "rack", badge: "cat", detected })).toBe("fedora");
  });

  it("never draws a redundant badge or one that is not a system", () => {
    expect(machineBadgeOf({ icon: "ubuntu", detected })).toBeNull();
    expect(machineBadgeOf({ icon: "wsl", detected })).toBe("fedora");
    expect(machineBadgeOf({ icon: "ubuntu", badge: "ubuntu", detected })).toBeNull();
  });

  it("falls back to the older kind for a look it cannot draw", () => {
    expect(knownMachineLook({ icon: "from-the-future", badge: "ubuntu" }, "laptop")).toEqual({
      icon: "laptop",
      badge: "ubuntu",
    });
    expect(knownMachineLook({ icon: "from-the-future", badge: null }, undefined)).toBeNull();
  });

  it("keeps setting words apart from icon names", () => {
    const isId = Schema.is(MachineIconId);
    expect(["none", "auto", "Rack", "../x", "nonesuch", "chess-rook"].filter(isId)).toEqual([
      "nonesuch",
      "chess-rook",
    ]);
  });
});
