/**
 * The Linux builds of Claude Code, Codex, and OpenCode that container threads run. This machine
 * usually cannot execute them, so the store reads each file's ELF header where it would otherwise
 * run `--version`; the publisher's digest and package manifest still fix the version.
 */
export type LinuxHarness = "claude-code" | "codex" | "opencode";
/** Docker's words for the CPU, as the tools volume uses them. */
export type LinuxHarnessArch = "arm64" | "amd64";
export type LinuxHarnessKey = `${LinuxHarness}-linux-${LinuxHarnessArch}`;

const KEY = /^(?:claude-code|codex|opencode)-linux-(arm64|amd64)$/;
const MACHINES: Record<LinuxHarnessArch, number> = { amd64: 0x3e, arm64: 0xb7 };
export const ELF_HEADER_BYTES = 20;

export const linuxHarnessKey = (harness: LinuxHarness, arch: LinuxHarnessArch): LinuxHarnessKey =>
  `${harness}-linux-${arch}`;

/** The CPU a store key's files must be built for, or null for a tool this machine runs itself. */
export function linuxHarnessArch(tool: string): LinuxHarnessArch | null {
  const arch = KEY.exec(tool)?.[1];
  return arch === "arm64" || arch === "amd64" ? arch : null;
}

/** Whether `header`, a file's first 20 bytes, starts a 64-bit Linux program for `arch`. */
export function isLinuxExecutable(header: Uint8Array, arch: LinuxHarnessArch): boolean {
  if (header.byteLength < ELF_HEADER_BYTES) return false;
  const view = new DataView(header.buffer, header.byteOffset, header.byteLength);
  const type = view.getUint16(16, true);
  return (
    view.getUint32(0) === 0x7f454c46 &&
    // 64-bit, little-endian, current ELF version.
    view.getUint8(4) === 2 &&
    view.getUint8(5) === 1 &&
    view.getUint8(6) === 1 &&
    // A fixed-position or a position-independent executable.
    (type === 2 || type === 3) &&
    view.getUint16(18, true) === MACHINES[arch]
  );
}
