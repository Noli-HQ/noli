import type { MachineIconGroup } from "@noli/contracts/machineIcons";
import type { MachineGlyphs } from "@noli/shared/brand/machineGlyphs/glyph";

const load = (group: MachineIconGroup): Promise<MachineGlyphs> => {
  switch (group) {
    case "hardware":
      return import("@noli/shared/brand/machineGlyphs/hardware").then((m) => m.hardwareGlyphs);
    case "systems":
      return import("@noli/shared/brand/machineGlyphs/systems").then((m) => m.systemsGlyphs);
    case "linux":
      return import("@noli/shared/brand/machineGlyphs/linux").then((m) => m.linuxGlyphs);
    case "virtual":
      return import("@noli/shared/brand/machineGlyphs/virtual").then((m) => m.virtualGlyphs);
    case "clouds":
      return import("@noli/shared/brand/machineGlyphs/clouds").then((m) => m.cloudsGlyphs);
    case "makers":
      return import("@noli/shared/brand/machineGlyphs/makers").then((m) => m.makersGlyphs);
    case "roles":
      return import("@noli/shared/brand/machineGlyphs/roles").then((m) => m.rolesGlyphs);
    case "fun":
      return import("@noli/shared/brand/machineGlyphs/fun").then((m) => m.funGlyphs);
    case "mobile":
      return import("@noli/shared/brand/machineGlyphs/mobile").then((m) => m.mobileGlyphs);
  }
};

const loaded = new Map<MachineIconGroup, MachineGlyphs>();
const loading = new Set<MachineIconGroup>();
const listeners = new Map<MachineIconGroup, Set<() => void>>();

export const machineGlyphsOf = (group: MachineIconGroup): MachineGlyphs | undefined =>
  loaded.get(group);

/** Loads a group while something draws it. A failed load is tried again by the next icon. */
export const subscribeMachineGlyphs = (group: MachineIconGroup, listener: () => void) => {
  const waiting = listeners.get(group) ?? new Set();
  listeners.set(group, waiting);
  waiting.add(listener);
  if (!loaded.has(group) && !loading.has(group)) {
    loading.add(group);
    void load(group)
      .then((glyphs) => {
        loaded.set(group, glyphs);
        for (const notify of waiting) notify();
      })
      .catch(() => undefined)
      .finally(() => loading.delete(group));
  }
  return () => {
    waiting.delete(listener);
  };
};
