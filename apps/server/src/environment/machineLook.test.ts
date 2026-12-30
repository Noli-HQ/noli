import { describe, expect, it } from "vite-plus/test";

import { machineLookOf, parseOsRelease, type MachineFacts } from "./machineLook.ts";

const linux = (facts: Partial<MachineFacts>, osRelease = "ID=ubuntu\nID_LIKE=debian") =>
  machineLookOf({
    platform: "linux",
    kind: null,
    osRelease: parseOsRelease(osRelease),
    ...facts,
  });

describe("machineLookOf", () => {
  it.each([
    ["a QEMU guest", { kind: "cloud", vendor: "QEMU" }, "vm"],
    // Lenovo puts a machine type where others put the name.
    ["a ThinkPad", { vendor: "LENOVO", product: "20XW", version: "ThinkPad X1" }, "thinkpad"],
    ["another Lenovo", { vendor: "LENOVO", product: "82XX", kind: "laptop" }, "lenovo"],
    ["a Raspberry Pi", { deviceTree: "Raspberry Pi 5 Model B Rev 1.0" }, "raspberry-pi"],
    ["EC2", { kind: "cloud", vendor: "Amazon EC2", product: "m7i.large" }, "aws"],
    ["Azure", { kind: "cloud", vendor: "Microsoft Corporation", azure: true }, "azure"],
    ["a Google VM", { vendor: "Google", product: "Google Compute Engine" }, "google-cloud"],
    ["a Chromebook", { vendor: "Google", product: "Brya", kind: "laptop" }, "google"],
    ["a Proxmox host", { vendor: "Dell Inc.", kind: "server", appliance: "proxmox" }, "proxmox"],
    ["a plain rack server", { vendor: "Unknown", chassis: "23", kind: "server" }, "rack"],
    ["Docker on a WSL kernel", { container: "docker", wsl: true }, "docker"],
    ["a pod", { container: "kubernetes" }, "kubernetes"],
    ["Podman", { container: "other" }, "container"],
    ["WSL", { wsl: true, kind: "linux" }, "wsl"],
    ["a machine that says nothing", {}, "server"],
  ] satisfies ReadonlyArray<readonly [string, Partial<MachineFacts>, string]>)(
    "recognizes %s",
    (_name, facts, icon) => {
      expect(linux(facts)).toEqual({ icon, badge: "ubuntu" });
    },
  );

  it.each([
    ['ID=fedora\nVARIANT_ID="kde"', "fedora"],
    ["ID=fedora\nVARIANT_ID=nobara", "nobara"],
    ['ID="opensuse-tumbleweed"', "opensuse"],
    ["ID=someremix\nID_LIKE='foo arch'", "arch"],
    ["ID=someremix", "linux"],
    ["", "linux"],
  ])("reads the system from %j", (release, badge) => {
    expect(linux({}, release).badge).toBe(badge);
  });

  it("recognizes Macs, real and virtual", () => {
    const mac = (product: string) => machineLookOf({ platform: "darwin", kind: null, product });
    expect(mac("MacBook Pro (14-inch)")).toEqual({ icon: "laptop", badge: "apple" });
    expect(mac("iMac21,1").icon).toBe("all-in-one");
    expect(mac("VirtualMac2,1").icon).toBe("vm");
  });

  it("leaves an unclear Windows machine generic", () => {
    expect(machineLookOf({ platform: "win32", kind: null, vendor: "OEM", chassis: "2" })).toEqual({
      icon: "server",
      badge: "windows",
    });
  });
});
