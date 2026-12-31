import { EnvironmentMachineKind } from "@noli/contracts/environment";
import {
  isKnownMachineIcon,
  machineBadgeOf,
  machineFallbackKind,
  type MachineLook,
  sameMachineLook,
} from "@noli/contracts/machineIcons";
import type {
  ServerSettings as ServerSettingsType,
  ServerSettingsError,
} from "@noli/contracts/settings";
import * as HostProcess from "@noli/shared/HostProcess";
import { windowsPowerShellPath } from "@noli/shared/windowsSystem";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import { machineLookOf, parseOsRelease, type MachineFacts } from "./machineLook.ts";

const DMI_ROOT = "/sys/class/dmi/id";
const KERNEL_RELEASE_PATH = "/proc/sys/kernel/osrelease";

// SMBIOS 3.x System Enclosure types (table 17).
const DMI_CHASSIS_KINDS: Readonly<Record<string, EnvironmentMachineKind>> = {
  "3": "desktop",
  "4": "desktop",
  "5": "desktop",
  "6": "desktop",
  "7": "desktop",
  "8": "laptop",
  "9": "laptop",
  "10": "laptop",
  "13": "desktop",
  "14": "laptop",
  "15": "desktop",
  "16": "desktop",
  "17": "server",
  "18": "server",
  "19": "server",
  "20": "server",
  "21": "server",
  "22": "server",
  "23": "server",
  "24": "server",
  "28": "server",
  "31": "laptop",
  "32": "laptop",
  "35": "desktop",
};

// VMs read as cloud regardless of chassis. Match Hyper-V's product, since Surface shares its vendor.
const VIRTUALIZATION_MARKERS = [
  "qemu",
  "kvm",
  "bochs",
  "vmware",
  "virtualbox",
  "innotek",
  "xen",
  "parallels",
  "amazon ec2",
  "google compute engine",
  "digitalocean",
  "hetzner",
  "linode",
  "vultr",
  "scaleway",
  "openstack",
  "cloud",
  "virtual machine",
];

function normalize(value: string | null | undefined): string | null {
  const trimmed = value?.trim();
  return trimmed && trimmed.length > 0 ? trimmed : null;
}

function machineKindFromAppleProductName(name: string): EnvironmentMachineKind | null {
  const normalized = name.trim().toLowerCase().replaceAll(/\s+/g, "");
  if (normalized.startsWith("macmini")) return "mac-mini";
  if (normalized.startsWith("macstudio")) return "mac-studio";
  if (normalized.startsWith("macbook")) return "laptop";
  if (normalized.startsWith("imac") || normalized.startsWith("macpro")) return "desktop";
  return null;
}

function namesVirtualMachine(sysVendor: string | null, productName: string | null): boolean {
  const vendorAndProduct = `${sysVendor ?? ""} ${productName ?? ""}`.toLowerCase();
  return VIRTUALIZATION_MARKERS.some((marker) => vendorAndProduct.includes(marker));
}

function machineKindFromDmi(input: {
  readonly chassisType: string | null;
  readonly sysVendor: string | null;
  readonly productName: string | null;
}): EnvironmentMachineKind | null {
  const productName = input.productName ?? "";
  if (namesVirtualMachine(input.sysVendor, input.productName)) {
    return "cloud";
  }
  const appleKind = machineKindFromAppleProductName(productName);
  if (appleKind !== null) {
    return appleKind;
  }
  return input.chassisType === null ? null : (DMI_CHASSIS_KINDS[input.chassisType] ?? null);
}

const readOptionalFile = Effect.fn("readOptionalFile")(function* (path: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* fileSystem.readFileString(path).pipe(
    Effect.map(normalize),
    Effect.orElseSucceed(() => null),
  );
});

const runProbe = Effect.fn("runMachineProbe")(function* (input: {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
}) {
  const processRunner = yield* ProcessRunner.ProcessRunner;
  return yield* processRunner
    .run({
      command: input.command,
      args: input.args,
      timeout: "5 seconds",
      timeoutBehavior: "timedOutResult",
    })
    .pipe(
      Effect.map((result) => (result.code === 0 ? normalize(result.stdout) : null)),
      Effect.orElseSucceed(() => null),
    );
});

export interface DetectedMachine {
  /** One of the seven kinds every version knows, or null when the hardware says nothing. */
  readonly kind: EnvironmentMachineKind | null;
  readonly look: MachineLook;
}

const detected = (facts: MachineFacts): DetectedMachine => ({
  kind: facts.kind,
  look: machineLookOf(facts),
});

// Apple silicon exposes IOKit's marketing name; Intel needs the hw.model fallback.
const detectDarwinMachine = Effect.fn("detectDarwinMachine")(function* () {
  const ioreg = yield* runProbe({ command: "ioreg", args: ["-rd1", "-n", "product"] });
  const marketed = ioreg?.match(/"product-name"\s*=\s*<"([^"]+)">/)?.[1] ?? null;
  const fromMarketed = marketed === null ? null : machineKindFromAppleProductName(marketed);
  if (fromMarketed !== null) {
    return detected({ platform: "darwin", kind: fromMarketed, product: marketed });
  }
  const model = yield* runProbe({ command: "sysctl", args: ["-n", "hw.model"] });
  const kind = model === null ? null : machineKindFromAppleProductName(model);
  return detected({ platform: "darwin", kind, product: model });
});

const fileExists = Effect.fnUntraced(function* (path: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* fileSystem.exists(path).pipe(Effect.orElseSucceed(() => false));
});

const detectContainer = Effect.fnUntraced(function* () {
  const env = yield* HostProcess.Environment;
  if (env.KUBERNETES_SERVICE_HOST !== undefined) return "kubernetes";
  if (yield* fileExists("/.dockerenv")) return "docker";
  // WSL with systemd names itself here, and is no container.
  const manager = env.container ?? (yield* readOptionalFile("/run/systemd/container"));
  if (manager !== null && manager !== "" && manager !== "wsl") return "other";
  return (yield* fileExists("/run/.containerenv")) ? "other" : null;
});

const APPLIANCE_FILES = [
  ["/etc/pve", "proxmox"],
  ["/etc/synoinfo.conf", "synology"],
  ["/etc/config/qpkg.conf", "qnap"],
  ["/etc/unraid-version", "unraid"],
  ["/usr/bin/midclt", "truenas"],
] as const;

const detectAppliance = Effect.fnUntraced(function* () {
  const found = yield* Effect.filter(APPLIANCE_FILES, ([path]) => fileExists(path), {
    concurrency: "unbounded",
  });
  return found[0]?.[1] ?? null;
});

// Azure's fixed asset tag. Any other tag can be a company's own, so only the answer leaves here.
const AZURE_ASSET_TAG = "7783-7084-3265-9085-8269-3286-77";

const detectLinuxMachine = Effect.fn("detectLinuxMachine")(function* () {
  const dmi = (name: string) => readOptionalFile(`${DMI_ROOT}/${name}`);
  const facts = yield* Effect.all(
    {
      kernelRelease: readOptionalFile(KERNEL_RELEASE_PATH),
      chassis: dmi("chassis_type"),
      vendor: dmi("sys_vendor"),
      product: dmi("product_name"),
      version: dmi("product_version"),
      family: dmi("product_family"),
      board: dmi("board_vendor"),
      azure: Effect.map(dmi("chassis_asset_tag"), (tag) => tag === AZURE_ASSET_TAG),
      // A device-tree string ends in a NUL byte.
      deviceTree: Effect.map(
        readOptionalFile("/proc/device-tree/model"),
        (model) => model?.replaceAll("\0", "") ?? null,
      ),
      osRelease: readOptionalFile("/etc/os-release").pipe(
        Effect.filterOrElse(
          (text) => text !== null,
          () => readOptionalFile("/usr/lib/os-release"),
        ),
        Effect.map((text) => (text === null ? null : parseOsRelease(text))),
      ),
      container: detectContainer(),
      appliance: detectAppliance(),
    },
    { concurrency: "unbounded" },
  );
  const wsl = facts.kernelRelease?.toLowerCase().includes("microsoft") === true;
  // Check WSL first; WSL 2 presents as a Hyper-V VM in DMI.
  const kind = wsl
    ? "linux"
    : machineKindFromDmi({
        chassisType: facts.chassis,
        sysVendor: facts.vendor,
        productName: facts.product,
      });
  return detected({ ...facts, platform: "linux", kind, wsl });
});

const text = Schema.optionalKey(Schema.NullOr(Schema.String));
const WindowsMachine = Schema.fromJsonString(
  Schema.Struct({
    chassis: Schema.optionalKey(Schema.NullOr(Schema.Number)),
    vendor: text,
    product: text,
    family: text,
    version: text,
  }),
);
const decodeWindowsMachine = Schema.decodeUnknownEffect(WindowsMachine);

// Three classes hold these, and each may fail alone.
const WINDOWS_MACHINE_SCRIPT = [
  "$ErrorActionPreference = 'SilentlyContinue'",
  "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)",
  "$e = Get-CimInstance Win32_SystemEnclosure -Property ChassisTypes | Select-Object -First 1",
  "$s = Get-CimInstance Win32_ComputerSystem -Property Manufacturer,Model,SystemFamily",
  "$p = Get-CimInstance Win32_ComputerSystemProduct -Property Version | Select-Object -First 1",
  "$c = if ($e) { $e.ChassisTypes | Select-Object -First 1 }",
  "@{ chassis = $c; vendor = $s.Manufacturer; product = $s.Model; family = $s.SystemFamily; version = $p.Version } | ConvertTo-Json -Compress",
].join("; ");

const detectWindowsMachine = Effect.fn("detectWindowsMachine")(function* () {
  const output = yield* runProbe({
    command: windowsPowerShellPath(yield* HostProcess.Environment),
    args: ["-NoProfile", "-NonInteractive", "-Command", WINDOWS_MACHINE_SCRIPT],
  });
  const facts = yield* decodeWindowsMachine(output).pipe(
    Effect.orElseSucceed((): typeof WindowsMachine.Type => ({})),
  );
  const chassis = typeof facts.chassis === "number" ? String(facts.chassis) : null;
  const kind = machineKindFromDmi({
    chassisType: chassis,
    sysVendor: facts.vendor ?? null,
    productName: facts.product ?? null,
  });
  return detected({ ...facts, platform: "win32", kind, chassis });
});

/**
 * Whether this is a Linux virtual machine. Unlike the machine kind, no setting overrides it, because
 * it decides what the server exposes. The CPU flag catches x86 hosts whose DMI names no known vendor.
 */
export const isLinuxVirtualMachine = Effect.fn("isLinuxVirtualMachine")(function* () {
  const [kernelRelease, sysVendor, productName, cpuInfo] = yield* Effect.all([
    readOptionalFile(KERNEL_RELEASE_PATH),
    readOptionalFile(`${DMI_ROOT}/sys_vendor`),
    readOptionalFile(`${DMI_ROOT}/product_name`),
    readOptionalFile("/proc/cpuinfo"),
  ]);
  // WSL runs on the user's own Windows machine.
  if (kernelRelease?.toLowerCase().includes("microsoft")) return false;
  // Every Linux host can read its CPU info, so a failed read must not open the LAN.
  return (
    cpuInfo === null ||
    namesVirtualMachine(sysVendor, productName) ||
    /^flags\s*:.*\bhypervisor\b/m.test(cpuInfo)
  );
});

// Overrides detection, e.g. for staged demos on a VM that should read as a laptop.
const machineKindOverride = Config.schema(
  EnvironmentMachineKind,
  "NOLI_ENVIRONMENT_MACHINE_KIND",
).pipe(Config.option);

export const detectServerMachine = Effect.fn("detectServerMachine")(function* (): Effect.fn.Return<
  DetectedMachine,
  never,
  ProcessRunner.ProcessRunner | FileSystem.FileSystem
> {
  const override = yield* machineKindOverride.pipe(
    Effect.orElseSucceed(() => Option.none<EnvironmentMachineKind>()),
  );
  if (Option.isSome(override)) {
    return { kind: override.value, look: { icon: override.value, badge: null } };
  }
  switch (yield* HostProcess.Platform) {
    case "darwin":
      return yield* detectDarwinMachine();
    case "win32":
      return yield* detectWindowsMachine();
    default:
      return yield* detectLinuxMachine();
  }
});

/** What this machine shows for itself: its look, and the kind an older version shows instead. */
export interface ShownMachine {
  readonly kind: EnvironmentMachineKind;
  readonly look: MachineLook;
}

const sameShown = (a: ShownMachine, b: ShownMachine) =>
  a.kind === b.kind && sameMachineLook(a.look, b.look);

/**
 * How every surface shows this machine: the icon and badge chosen in its settings, else what it
 * detects itself to be. Probed once per process; Mesh and fleet statements carry the result.
 */
export class ServerMachine extends Context.Service<
  ServerMachine,
  {
    /** What it detects, waiting for the probe. Nothing a client waits on may use this. */
    readonly detected: Effect.Effect<DetectedMachine>;
    /** The same without the wait on Windows, whose probe takes seconds: null until it answers. */
    readonly detectedNow: Effect.Effect<DetectedMachine | null>;
    /**
     * Null while `detectedNow` is. Fails when settings cannot be read, so no caller signs a
     * substitute for the chosen icon.
     */
    readonly shown: Effect.Effect<ShownMachine | null, ServerSettingsError>;
    /** What it shows after each change to it; the first may repeat the current one. */
    readonly shownChanges: Stream.Stream<ShownMachine>;
  }
>()("noli/environment/ServerEnvironmentMachine/ServerMachine") {}

// Probes spawn OS commands, so they start with the server and every reader joins the one run.
/** Without the process runner, for tests that stand in for the commands the probe runs. */
export const layerProbed = Layer.effect(
  ServerMachine,
  Effect.gen(function* () {
    const settings = yield* ServerSettings.ServerSettingsService;
    const slow = yield* HostProcess.isWindows;
    const probe = yield* Effect.forkScoped(detectServerMachine());
    const detected = Fiber.join(probe);
    const detectedNow = slow
      ? Effect.suspend(() => (probe.pollUnsafe() === undefined ? Effect.succeed(null) : detected))
      : detected;
    const shownBy = (
      current: Pick<ServerSettingsType, "environmentIcon" | "environmentBadge">,
      machine: DetectedMachine,
    ): ShownMachine => {
      const input = {
        icon: current.environmentIcon,
        badge: current.environmentBadge,
        detected: machine.look,
        detectedKind: machine.kind,
      };
      return {
        kind: machineFallbackKind(input),
        // An icon or badge newer than this version still goes out: a newer machine can draw it.
        look: {
          icon: current.environmentIcon ?? machine.look.icon,
          badge:
            current.environmentBadge === null ||
            current.environmentBadge === "none" ||
            isKnownMachineIcon(current.environmentBadge)
              ? machineBadgeOf(input)
              : current.environmentBadge,
        },
      };
    };
    const changed = settings.streamChanges.pipe(
      Stream.mapEffect((current) => Effect.map(detected, (machine) => shownBy(current, machine))),
    );
    // Whoever read null meanwhile hears the answer here.
    const answered = Stream.fromEffect(
      Effect.zipWith(detected, settings.credentialSettings, (machine, current) =>
        shownBy(current, machine),
      ),
    ).pipe(Stream.catchCause(() => Stream.empty));
    return ServerMachine.of({
      detected,
      detectedNow,
      // The strict read: a malformed settings file must not sign the defaults' icon.
      shown: Effect.flatMap(detectedNow, (machine) =>
        machine === null
          ? Effect.succeed(null)
          : Effect.map(settings.credentialSettings, (current) => shownBy(current, machine)),
      ),
      shownChanges: (slow ? Stream.merge(answered, changed) : changed).pipe(
        Stream.changesWith(sameShown),
      ),
    });
  }),
);

export const layer = layerProbed.pipe(Layer.provide(ProcessRunner.layer));
