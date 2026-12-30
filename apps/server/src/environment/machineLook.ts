import type { EnvironmentMachineKind } from "@noli/contracts/environment";
import {
  isMachineBadge,
  type KnownMachineIconId,
  type MachineLook,
} from "@noli/contracts/machineIcons";

/** What a machine says about itself. Only the ids `machineLookOf` returns ever leave this module. */
export interface MachineFacts {
  readonly platform: "darwin" | "linux" | "win32";
  readonly kind: EnvironmentMachineKind | null;
  readonly vendor?: string | null | undefined;
  readonly product?: string | null | undefined;
  readonly version?: string | null | undefined;
  readonly family?: string | null | undefined;
  readonly board?: string | null | undefined;
  readonly deviceTree?: string | null | undefined;
  readonly chassis?: string | null | undefined;
  readonly wsl?: boolean | undefined;
  readonly container?: "kubernetes" | "docker" | "other" | null | undefined;
  readonly azure?: boolean | undefined;
  /** What the system is an appliance for, from a file only it has. */
  readonly appliance?: "proxmox" | "synology" | "qnap" | "unraid" | "truenas" | null | undefined;
  readonly osRelease?: OsRelease | null | undefined;
}

export interface OsRelease {
  readonly id: string | null;
  readonly variantId: string | null;
  readonly idLike: ReadonlyArray<string>;
}

type Match = readonly [RegExp, KnownMachineIconId];

const matchIn = (table: ReadonlyArray<Match>, text: string): KnownMachineIconId | null =>
  table.find(([pattern]) => pattern.test(text))?.[1] ?? null;

// Matched against vendor, product, version, family, board and device tree together.
const PRODUCTS: ReadonlyArray<Match> = [
  [/\braspberry pi\b/, "raspberry-pi"],
  [/\bvalve\b.*\b(?:jupiter|galileo)\b/, "steam-deck"],
  [/\bthinkpad\b/, "thinkpad"],
  [/^framework\b/, "framework"],
  [/\bnvidia\b.*\b(?:jetson|dgx)\b/, "nvidia"],
  [/\bsynology\b/, "synology"],
  [/\bqnap\b/, "qnap"],
  [/\balienware\b/, "alienware"],
  [/\brepublic of gamers\b|\basus.*\brog\b/, "asus-rog"],
  [/\bmacbook/, "laptop"],
  [/\bmac ?mini/, "mac-mini"],
  [/\bmac ?studio/, "mac-studio"],
  [/\bimac/, "all-in-one"],
  [/\bmac ?pro\b|\bmacpro/, "mac-pro"],
];

const CLOUDS: ReadonlyArray<Match> = [
  [/\bamazon ec2\b/, "aws"],
  // The product, since Google is also the vendor of Chromebooks.
  [/\bgoogle compute engine\b/, "google-cloud"],
  [/\bdigitalocean\b/, "digitalocean"],
  [/\bhetzner\b/, "hetzner"],
  [/\bvultr\b/, "vultr"],
  [/\b(?:linode|akamai)\b/, "akamai"],
  [/\bscaleway\b/, "scaleway"],
  [/\balibaba cloud\b/, "alibaba-cloud"],
  [/\bopenstack\b/, "openstack"],
];

const HYPERVISORS: ReadonlyArray<Match> = [
  [/\bvmware\b/, "vmware"],
  [/\bvirtualbox\b|\binnotek\b/, "virtualbox"],
  [/\bvirtualmac/, "vm"],
];

// Matched against the vendor alone.
const MAKERS: ReadonlyArray<Match> = [
  [/^dell\b/, "dell"],
  [/^(?:hp|hpe|hewlett)\b/, "hp"],
  [/^lenovo\b/, "lenovo"],
  [/^asus/, "asus"],
  [/^acer\b/, "acer"],
  [/^micro-star\b|^msi\b/, "msi"],
  [/^samsung\b/, "samsung"],
  [/^(?:sony|vaio)\b/, "sony"],
  [/^(?:toshiba|dynabook)\b/, "toshiba"],
  [/^panasonic\b/, "panasonic"],
  [/^lg electronics\b/, "lg"],
  [/^huawei\b/, "huawei"],
  [/^(?:xiaomi|timi)\b/, "xiaomi"],
  [/^fujitsu\b/, "fujitsu"],
  [/^sharp\b/, "sharp"],
  [/^google\b/, "google"],
  [/^system76\b/, "system76"],
  [/^tuxedo\b/, "tuxedo"],
  [/^purism\b/, "purism"],
  [/^razer\b/, "razer"],
];

// SMBIOS enclosure types that say more than the seven kinds do.
const CHASSIS: Readonly<Record<string, KnownMachineIconId>> = {
  "6": "tower",
  "7": "tower",
  "11": "handheld",
  "13": "all-in-one",
  "17": "rack",
  "23": "rack",
  "28": "blade-server",
  "35": "mac-mini",
};

const OS_IDS: Readonly<Record<string, KnownMachineIconId>> = {
  linuxmint: "mint",
  pop: "pop-os",
  sles: "suse",
  "sle-micro": "suse",
  "fedora-asahi-remix": "asahi",
  "asahi-remix": "asahi",
  mx: "mx-linux",
  raspbian: "debian",
};

const systemOf = (id: string | null | undefined): KnownMachineIconId | null => {
  if (id === null || id === undefined) return null;
  const name = OS_IDS[id] ?? (id.startsWith("opensuse") ? "opensuse" : id);
  return isMachineBadge(name) ? name : null;
};

const linuxBadge = (release: OsRelease | null | undefined): KnownMachineIconId =>
  [release?.variantId, release?.id, ...(release?.idLike ?? [])].reduce<KnownMachineIconId | null>(
    (found, id) => found ?? systemOf(id),
    null,
  ) ?? "linux";

const iconOf = (facts: MachineFacts): KnownMachineIconId => {
  // A container shares its host's kernel, so one on WSL also reads as WSL: ask about it first.
  if (facts.container === "kubernetes" || facts.container === "docker") return facts.container;
  if (facts.container === "other") return "container";
  if (facts.wsl === true) return "wsl";
  if (facts.appliance === "synology" || facts.appliance === "qnap") return facts.appliance;
  const vendor = (facts.vendor ?? "").toLowerCase();
  const all = [vendor, facts.product, facts.version, facts.family, facts.board, facts.deviceTree]
    .filter((part) => typeof part === "string" && part !== "")
    .join(" ")
    .toLowerCase();
  return (
    (facts.appliance === "unraid" || facts.appliance === "truenas" ? facts.appliance : null) ??
    matchIn(PRODUCTS, all) ??
    (facts.azure === true ? "azure" : null) ??
    matchIn(CLOUDS, all) ??
    matchIn(HYPERVISORS, all) ??
    (facts.kind === "cloud" ? "vm" : null) ??
    (facts.appliance === "proxmox" ? "proxmox" : null) ??
    matchIn(MAKERS, vendor) ??
    CHASSIS[facts.chassis ?? ""] ??
    facts.kind ??
    "server"
  );
};

/** The icon and badge a machine shows until someone chooses others. */
export const machineLookOf = (facts: MachineFacts): MachineLook => ({
  icon: iconOf(facts),
  badge:
    facts.platform === "darwin"
      ? "apple"
      : facts.platform === "win32"
        ? "windows"
        : linuxBadge(facts.osRelease),
});

/** Reads os-release, whose values may be quoted. */
export const parseOsRelease = (text: string): OsRelease => {
  const values = new Map(
    text.split("\n").flatMap((line) => {
      const match = /^([A-Z_]+)=(.*)$/.exec(line.trim());
      return match === null
        ? []
        : [[match[1]!, match[2]!.replace(/^(["'])(.*)\1$/, "$2").toLowerCase()] as const];
    }),
  );
  return {
    id: values.get("ID") || null,
    variantId: values.get("VARIANT_ID") || null,
    idLike: (values.get("ID_LIKE") ?? "").split(/\s+/).filter((id) => id !== ""),
  };
};
