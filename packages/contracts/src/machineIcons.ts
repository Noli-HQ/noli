import * as Schema from "effect/Schema";

import type { EnvironmentMachineKind } from "./environment.ts";

export type MachineIconGroup =
  | "hardware"
  | "systems"
  | "linux"
  | "virtual"
  | "clouds"
  | "makers"
  | "roles"
  | "fun"
  | "mobile";

export interface MachineIcon {
  readonly group: MachineIconGroup;
  /** The nearest kind an older version can show, or null when none is near. */
  readonly kind: EnvironmentMachineKind | null;
  /** An operating system, the only icons that can be a badge. */
  readonly os?: true;
}

/**
 * Every icon a machine can show. Startup code reads this, so it holds no labels, search terms or
 * drawings: those are in `@noli/shared/brand/machineGlyphs/<group>`, loaded when a group is drawn.
 * `mobile` icons are for phones and tablets, which pick their own; a server is never offered one.
 */
const CATALOG = {
  server: { group: "hardware", kind: "server" },
  desktop: { group: "hardware", kind: "desktop" },
  laptop: { group: "hardware", kind: "laptop" },
  "mac-mini": { group: "hardware", kind: "mac-mini" },
  "mac-studio": { group: "hardware", kind: "mac-studio" },
  tower: { group: "hardware", kind: "desktop" },
  "all-in-one": { group: "hardware", kind: "desktop" },
  rack: { group: "hardware", kind: "server" },
  "blade-server": { group: "hardware", kind: "server" },
  nas: { group: "hardware", kind: "server" },
  board: { group: "hardware", kind: "mac-mini" },
  "gpu-box": { group: "hardware", kind: "server" },
  chip: { group: "hardware", kind: "server" },
  microchip: { group: "hardware", kind: "server" },
  circuit: { group: "hardware", kind: "server" },
  handheld: { group: "hardware", kind: "laptop" },
  "docked-laptop": { group: "hardware", kind: "laptop" },
  "dual-monitor": { group: "hardware", kind: "desktop" },
  ultrawide: { group: "hardware", kind: "desktop" },
  "closed-laptop": { group: "hardware", kind: "laptop" },
  "mac-pro": { group: "hardware", kind: "desktop" },
  "cube-pc": { group: "hardware", kind: "mac-mini" },
  cluster: { group: "hardware", kind: "server" },
  "stacked-minis": { group: "hardware", kind: "mac-mini" },
  wsl: { group: "hardware", kind: "linux" },
  apple: { group: "systems", kind: "desktop", os: true },
  windows: { group: "systems", kind: "desktop", os: true },
  linux: { group: "systems", kind: "linux", os: true },
  ubuntu: { group: "linux", kind: "linux", os: true },
  debian: { group: "linux", kind: "linux", os: true },
  rhel: { group: "linux", kind: "linux", os: true },
  fedora: { group: "linux", kind: "linux", os: true },
  mint: { group: "linux", kind: "linux", os: true },
  arch: { group: "linux", kind: "linux", os: true },
  nixos: { group: "linux", kind: "linux", os: true },
  rocky: { group: "linux", kind: "linux", os: true },
  almalinux: { group: "linux", kind: "linux", os: true },
  centos: { group: "linux", kind: "linux", os: true },
  opensuse: { group: "linux", kind: "linux", os: true },
  suse: { group: "linux", kind: "linux", os: true },
  alpine: { group: "linux", kind: "linux", os: true },
  manjaro: { group: "linux", kind: "linux", os: true },
  endeavouros: { group: "linux", kind: "linux", os: true },
  cachyos: { group: "linux", kind: "linux", os: true },
  "pop-os": { group: "linux", kind: "linux", os: true },
  kali: { group: "linux", kind: "linux", os: true },
  gentoo: { group: "linux", kind: "linux", os: true },
  void: { group: "linux", kind: "linux", os: true },
  asahi: { group: "linux", kind: "linux", os: true },
  omarchy: { group: "linux", kind: "linux", os: true },
  kubuntu: { group: "linux", kind: "linux", os: true },
  xubuntu: { group: "linux", kind: "linux", os: true },
  lubuntu: { group: "linux", kind: "linux", os: true },
  "ubuntu-mate": { group: "linux", kind: "linux", os: true },
  zorin: { group: "linux", kind: "linux", os: true },
  elementary: { group: "linux", kind: "linux", os: true },
  deepin: { group: "linux", kind: "linux", os: true },
  "mx-linux": { group: "linux", kind: "linux", os: true },
  nobara: { group: "linux", kind: "linux", os: true },
  garuda: { group: "linux", kind: "linux", os: true },
  artix: { group: "linux", kind: "linux", os: true },
  solus: { group: "linux", kind: "linux", os: true },
  slackware: { group: "linux", kind: "linux", os: true },
  parrot: { group: "linux", kind: "linux", os: true },
  qubes: { group: "linux", kind: "linux", os: true },
  tails: { group: "linux", kind: "linux", os: true },
  cloud: { group: "virtual", kind: "cloud" },
  vm: { group: "virtual", kind: "cloud" },
  "vm-screen": { group: "virtual", kind: "cloud" },
  "vm-stacked": { group: "virtual", kind: "cloud" },
  container: { group: "virtual", kind: "server" },
  docker: { group: "virtual", kind: "server" },
  kubernetes: { group: "virtual", kind: "server" },
  proxmox: { group: "virtual", kind: "server" },
  vmware: { group: "virtual", kind: "cloud" },
  qemu: { group: "virtual", kind: "cloud" },
  virtualbox: { group: "virtual", kind: "cloud" },
  lxc: { group: "virtual", kind: "server" },
  openstack: { group: "virtual", kind: "cloud" },
  nutanix: { group: "virtual", kind: "cloud" },
  citrix: { group: "virtual", kind: "cloud" },
  vagrant: { group: "virtual", kind: "cloud" },
  "cloud-desktop": { group: "virtual", kind: "cloud" },
  aws: { group: "clouds", kind: "cloud" },
  azure: { group: "clouds", kind: "cloud" },
  "google-cloud": { group: "clouds", kind: "cloud" },
  digitalocean: { group: "clouds", kind: "cloud" },
  hetzner: { group: "clouds", kind: "cloud" },
  vultr: { group: "clouds", kind: "cloud" },
  akamai: { group: "clouds", kind: "cloud" },
  ovh: { group: "clouds", kind: "cloud" },
  scaleway: { group: "clouds", kind: "cloud" },
  "fly-io": { group: "clouds", kind: "cloud" },
  railway: { group: "clouds", kind: "cloud" },
  render: { group: "clouds", kind: "cloud" },
  "alibaba-cloud": { group: "clouds", kind: "cloud" },
  github: { group: "clouds", kind: "cloud" },
  coder: { group: "clouds", kind: "cloud" },
  "raspberry-pi": { group: "makers", kind: "mac-mini" },
  "steam-deck": { group: "makers", kind: "laptop" },
  steam: { group: "makers", kind: "desktop" },
  framework: { group: "makers", kind: "laptop" },
  nvidia: { group: "makers", kind: "server" },
  synology: { group: "makers", kind: "server" },
  truenas: { group: "makers", kind: "server" },
  unraid: { group: "makers", kind: "server" },
  qnap: { group: "makers", kind: "server" },
  hp: { group: "makers", kind: "desktop" },
  dell: { group: "makers", kind: "desktop" },
  lenovo: { group: "makers", kind: "laptop" },
  thinkpad: { group: "makers", kind: "laptop" },
  asus: { group: "makers", kind: "laptop" },
  "asus-rog": { group: "makers", kind: "laptop" },
  acer: { group: "makers", kind: "laptop" },
  msi: { group: "makers", kind: "desktop" },
  samsung: { group: "makers", kind: "laptop" },
  sony: { group: "makers", kind: "laptop" },
  toshiba: { group: "makers", kind: "laptop" },
  panasonic: { group: "makers", kind: "laptop" },
  lg: { group: "makers", kind: "laptop" },
  huawei: { group: "makers", kind: "laptop" },
  xiaomi: { group: "makers", kind: "laptop" },
  fujitsu: { group: "makers", kind: "desktop" },
  sharp: { group: "makers", kind: "laptop" },
  google: { group: "makers", kind: "laptop" },
  system76: { group: "makers", kind: "laptop" },
  tuxedo: { group: "makers", kind: "laptop" },
  purism: { group: "makers", kind: "laptop" },
  alienware: { group: "makers", kind: "desktop" },
  razer: { group: "makers", kind: "laptop" },
  corsair: { group: "makers", kind: "desktop" },
  nzxt: { group: "makers", kind: "desktop" },
  intel: { group: "makers", kind: "desktop" },
  amd: { group: "makers", kind: "desktop" },
  qualcomm: { group: "makers", kind: "laptop" },
  home: { group: "roles", kind: null },
  office: { group: "roles", kind: null },
  lab: { group: "roles", kind: null },
  "build-box": { group: "roles", kind: null },
  database: { group: "roles", kind: "server" },
  "agent-box": { group: "roles", kind: null },
  "web-server": { group: "roles", kind: "server" },
  code: { group: "roles", kind: null },
  terminal: { group: "roles", kind: null },
  git: { group: "roles", kind: null },
  ci: { group: "roles", kind: null },
  tests: { group: "roles", kind: null },
  "test-bench": { group: "roles", kind: null },
  deploy: { group: "roles", kind: null },
  staging: { group: "roles", kind: null },
  production: { group: "roles", kind: null },
  backup: { group: "roles", kind: null },
  files: { group: "roles", kind: null },
  media: { group: "roles", kind: null },
  music: { group: "roles", kind: null },
  photos: { group: "roles", kind: null },
  gaming: { group: "roles", kind: "desktop" },
  streaming: { group: "roles", kind: null },
  mail: { group: "roles", kind: null },
  chat: { group: "roles", kind: null },
  calendar: { group: "roles", kind: null },
  monitoring: { group: "roles", kind: null },
  metrics: { group: "roles", kind: null },
  logs: { group: "roles", kind: null },
  security: { group: "roles", kind: null },
  firewall: { group: "roles", kind: null },
  vpn: { group: "roles", kind: null },
  bastion: { group: "roles", kind: null },
  training: { group: "roles", kind: "server" },
  inference: { group: "roles", kind: "server" },
  robotics: { group: "roles", kind: null },
  design: { group: "roles", kind: null },
  drawing: { group: "roles", kind: null },
  "video-edit": { group: "roles", kind: null },
  audio: { group: "roles", kind: null },
  writing: { group: "roles", kind: null },
  library: { group: "roles", kind: null },
  research: { group: "roles", kind: null },
  classroom: { group: "roles", kind: null },
  work: { group: "roles", kind: null },
  travel: { group: "roles", kind: null },
  couch: { group: "roles", kind: null },
  bedroom: { group: "roles", kind: null },
  kitchen: { group: "roles", kind: null },
  workshop: { group: "roles", kind: null },
  shared: { group: "roles", kind: null },
  spare: { group: "roles", kind: null },
  retired: { group: "roles", kind: null },
  "always-on": { group: "roles", kind: null },
  scheduled: { group: "roles", kind: null },
  solar: { group: "roles", kind: null },
  battery: { group: "roles", kind: null },
  finance: { group: "roles", kind: null },
  money: { group: "roles", kind: null },
  shopping: { group: "roles", kind: null },
  medical: { group: "roles", kind: null },
  science: { group: "roles", kind: null },
  weather: { group: "roles", kind: null },
  maps: { group: "roles", kind: null },
  warehouse: { group: "roles", kind: null },
  school: { group: "roles", kind: null },
  hospital: { group: "roles", kind: null },
  shop: { group: "roles", kind: null },
  castle: { group: "roles", kind: null },
  tent: { group: "roles", kind: null },
  car: { group: "roles", kind: null },
  truck: { group: "roles", kind: null },
  plane: { group: "roles", kind: null },
  ship: { group: "roles", kind: null },
  satellite: { group: "roles", kind: null },
  "radio-tower": { group: "roles", kind: null },
  globe: { group: "roles", kind: null },
  mountain: { group: "roles", kind: null },
  cat: { group: "fun", kind: null },
  dog: { group: "fun", kind: null },
  rabbit: { group: "fun", kind: null },
  turtle: { group: "fun", kind: null },
  bird: { group: "fun", kind: null },
  fish: { group: "fun", kind: null },
  snail: { group: "fun", kind: null },
  squirrel: { group: "fun", kind: null },
  panda: { group: "fun", kind: null },
  worm: { group: "fun", kind: null },
  bug: { group: "fun", kind: null },
  paw: { group: "fun", kind: null },
  ghost: { group: "fun", kind: null },
  skull: { group: "fun", kind: null },
  crown: { group: "fun", kind: null },
  rocket: { group: "fun", kind: null },
  sword: { group: "fun", kind: null },
  gem: { group: "fun", kind: null },
  dice: { group: "fun", kind: null },
  flame: { group: "fun", kind: null },
  snowflake: { group: "fun", kind: null },
  lightning: { group: "fun", kind: null },
  sun: { group: "fun", kind: null },
  moon: { group: "fun", kind: null },
  star: { group: "fun", kind: null },
  heart: { group: "fun", kind: null },
  anchor: { group: "fun", kind: null },
  atom: { group: "fun", kind: null },
  orbit: { group: "fun", kind: null },
  brain: { group: "fun", kind: null },
  tree: { group: "fun", kind: null },
  leaf: { group: "fun", kind: null },
  coffee: { group: "fun", kind: null },
  shield: { group: "fun", kind: null },
  key: { group: "fun", kind: null },
  hammer: { group: "fun", kind: null },
  wrench: { group: "fun", kind: null },
  microscope: { group: "fun", kind: null },
  telescope: { group: "fun", kind: null },
  bone: { group: "fun", kind: null },
  egg: { group: "fun", kind: null },
  shrimp: { group: "fun", kind: null },
  shell: { group: "fun", kind: null },
  feather: { group: "fun", kind: null },
  clover: { group: "fun", kind: null },
  flower: { group: "fun", kind: null },
  rose: { group: "fun", kind: null },
  sprout: { group: "fun", kind: null },
  palm: { group: "fun", kind: null },
  cherry: { group: "fun", kind: null },
  "apple-fruit": { group: "fun", kind: null },
  banana: { group: "fun", kind: null },
  grape: { group: "fun", kind: null },
  citrus: { group: "fun", kind: null },
  carrot: { group: "fun", kind: null },
  pizza: { group: "fun", kind: null },
  burger: { group: "fun", kind: null },
  donut: { group: "fun", kind: null },
  croissant: { group: "fun", kind: null },
  cookie: { group: "fun", kind: null },
  cake: { group: "fun", kind: null },
  "cake-slice": { group: "fun", kind: null },
  "ice-cream": { group: "fun", kind: null },
  popcorn: { group: "fun", kind: null },
  popsicle: { group: "fun", kind: null },
  lollipop: { group: "fun", kind: null },
  candy: { group: "fun", kind: null },
  soup: { group: "fun", kind: null },
  sandwich: { group: "fun", kind: null },
  beer: { group: "fun", kind: null },
  wine: { group: "fun", kind: null },
  martini: { group: "fun", kind: null },
  wand: { group: "fun", kind: null },
  swords: { group: "fun", kind: null },
  axe: { group: "fun", kind: null },
  bow: { group: "fun", kind: null },
  bomb: { group: "fun", kind: null },
  target: { group: "fun", kind: null },
  trophy: { group: "fun", kind: null },
  medal: { group: "fun", kind: null },
  puzzle: { group: "fun", kind: null },
  blocks: { group: "fun", kind: null },
  drama: { group: "fun", kind: null },
  party: { group: "fun", kind: null },
  balloon: { group: "fun", kind: null },
  gift: { group: "fun", kind: null },
  guitar: { group: "fun", kind: null },
  drum: { group: "fun", kind: null },
  piano: { group: "fun", kind: null },
  "boom-box": { group: "fun", kind: null },
  dumbbell: { group: "fun", kind: null },
  volleyball: { group: "fun", kind: null },
  bike: { group: "fun", kind: null },
  "roller-coaster": { group: "fun", kind: null },
  "ferris-wheel": { group: "fun", kind: null },
  sailboat: { group: "fun", kind: null },
  helicopter: { group: "fun", kind: null },
  tractor: { group: "fun", kind: null },
  umbrella: { group: "fun", kind: null },
  rainbow: { group: "fun", kind: null },
  tornado: { group: "fun", kind: null },
  waves: { group: "fun", kind: null },
  campfire: { group: "fun", kind: null },
  eclipse: { group: "fun", kind: null },
  earth: { group: "fun", kind: null },
  magnet: { group: "fun", kind: null },
  radiation: { group: "fun", kind: null },
  biohazard: { group: "fun", kind: null },
  fingerprint: { group: "fun", kind: null },
  eye: { group: "fun", kind: null },
  incognito: { group: "fun", kind: null },
  glasses: { group: "fun", kind: null },
  smile: { group: "fun", kind: null },
  angry: { group: "fun", kind: null },
  "rock-on": { group: "fun", kind: null },
  footprints: { group: "fun", kind: null },
  compass: { group: "fun", kind: null },
  hourglass: { group: "fun", kind: null },
  diamond: { group: "fun", kind: null },
  spade: { group: "fun", kind: null },
  club: { group: "fun", kind: null },
  "chess-knight": { group: "fun", kind: null },
  "chess-queen": { group: "fun", kind: null },
  "chess-rook": { group: "fun", kind: null },
  mask: { group: "fun", kind: null },
  bell: { group: "fun", kind: null },
  lightbulb: { group: "fun", kind: null },
  origami: { group: "fun", kind: null },
  turntable: { group: "fun", kind: null },
  fan: { group: "fun", kind: null },
  bubbles: { group: "fun", kind: null },
  iphone: { group: "mobile", kind: null },
  ipad: { group: "mobile", kind: null },
  "android-phone": { group: "mobile", kind: null },
  "android-tablet": { group: "mobile", kind: null },
  android: { group: "mobile", kind: null, os: true },
} as const satisfies Record<string, MachineIcon>;

export type KnownMachineIconId = keyof typeof CATALOG;
export const MACHINE_ICONS: Readonly<Record<KnownMachineIconId, MachineIcon>> = CATALOG;

/**
 * An icon as it travels: any well-formed name, so a newer machine's icon is kept here even while
 * this version cannot draw it. "none" and "auto" are words for a setting, never icons.
 */
export const MachineIconId = Schema.String.check(
  Schema.isMaxLength(64),
  Schema.isPattern(/^(?!(?:none|auto)$)[a-z0-9]+(?:-[a-z0-9]+)*$/),
);
export type MachineIconId = typeof MachineIconId.Type;

export const isKnownMachineIcon = (id: string | null | undefined): id is KnownMachineIconId =>
  typeof id === "string" && Object.hasOwn(CATALOG, id);

export const isMachineBadge = (id: string | null | undefined): id is KnownMachineIconId =>
  isKnownMachineIcon(id) && MACHINE_ICONS[id].os === true;

/** Whether a server may be given this icon, rather than a phone or tablet. */
export const isServerMachineIcon = (id: string | null | undefined): id is KnownMachineIconId =>
  isKnownMachineIcon(id) && MACHINE_ICONS[id].group !== "mobile";

/** What a machine shows for itself: its icon, and the operating system in its corner. */
export const MachineLook = Schema.Struct({
  icon: MachineIconId,
  badge: Schema.NullOr(MachineIconId),
});
export type MachineLook = typeof MachineLook.Type;

export const sameMachineLook = (
  a: MachineLook | null | undefined,
  b: MachineLook | null | undefined,
): boolean => a?.icon === b?.icon && a?.badge === b?.badge;

/** A chosen badge: one system, or none. The setting is null while it follows what is detected. */
export const MachineBadgeSetting = Schema.Union([Schema.Literal("none"), MachineIconId]);
export type MachineBadgeSetting = typeof MachineBadgeSetting.Type;

export interface MachineLookInput {
  /** The icon and badge settings; absent from servers that predate them. */
  readonly icon?: MachineIconId | null | undefined;
  readonly badge?: MachineBadgeSetting | null | undefined;
  readonly detected?: MachineLook | null | undefined;
  readonly detectedKind?: EnvironmentMachineKind | null | undefined;
}

/** The kind an older version shows for this machine. Total: every icon has one. */
export const machineFallbackKind = (input: MachineLookInput): EnvironmentMachineKind =>
  (isKnownMachineIcon(input.icon) ? MACHINE_ICONS[input.icon].kind : null) ??
  input.detectedKind ??
  "server";

/** The icon to draw: the chosen one, else the detected one, else the fallback kind. */
export const machineIconOf = (input: MachineLookInput): KnownMachineIconId =>
  isKnownMachineIcon(input.icon)
    ? input.icon
    : isKnownMachineIcon(input.detected?.icon)
      ? input.detected.icon
      : machineFallbackKind(input);

/**
 * The badge to draw. Like an icon, one this version lacks follows what is detected. An automatic
 * one stays away from an icon that already is a system.
 */
export const machineBadgeOf = (input: MachineLookInput): KnownMachineIconId | null => {
  const icon = machineIconOf(input);
  if (input.badge === "none") return null;
  if (isMachineBadge(input.badge)) return input.badge !== icon ? input.badge : null;
  const detected = input.detected?.badge;
  return isMachineBadge(detected) && !isMachineBadge(icon) ? detected : null;
};

/** What this version can draw of a look another machine sent beside its older `machine` kind. */
export const knownMachineLook = (
  look: MachineLook | null | undefined,
  machine: EnvironmentMachineKind | null | undefined,
): { readonly icon: KnownMachineIconId; readonly badge: KnownMachineIconId | null } | null => {
  if (look === null || look === undefined) {
    return machine === null || machine === undefined ? null : { icon: machine, badge: null };
  }
  const icon = isKnownMachineIcon(look.icon) ? look.icon : machine;
  if (icon === null || icon === undefined) return null;
  return { icon, badge: isMachineBadge(look.badge) && look.badge !== icon ? look.badge : null };
};
