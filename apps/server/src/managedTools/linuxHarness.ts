/**
 * The Linux builds of Claude Code, Codex, OpenCode, and Antigravity that container threads run. This machine
 * usually cannot execute them, so the store reads each file's ELF header where it would otherwise
 * run `--version`; the publisher's digest and package manifest still fix the version.
 */
export type LinuxHarness = "claude-code" | "codex" | "opencode" | "antigravity";
/** Docker's words for the CPU, as the tools volume uses them. */
export type LinuxHarnessArch = "arm64" | "amd64";
export type LinuxHarnessKey = `${LinuxHarness}-linux-${LinuxHarnessArch}`;

const KEY = /^(?:claude-code|codex|opencode|antigravity)-linux-(arm64|amd64)$/;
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

const PT_INTERP = 3;
const PROGRAM_HEADER_BYTES = 56;
/** Enough of a file to hold its ELF header and program headers. */
export const ELF_PROGRAM_HEADERS_BYTES = 64 * 1024;

/**
 * Whether `head`, a file's first bytes, starts a Linux program that loads no library from the image
 * it runs in. A user's own image may have no libc, or one the agent changed.
 */
export function isStaticLinuxExecutable(head: Uint8Array, arch: LinuxHarnessArch): boolean {
  if (!isLinuxExecutable(head, arch) || head.byteLength < 64) return false;
  const view = new DataView(head.buffer, head.byteOffset, head.byteLength);
  const offset = Number(view.getBigUint64(32, true));
  const entrySize = view.getUint16(54, true);
  const count = view.getUint16(56, true);
  if (count === 0 || entrySize !== PROGRAM_HEADER_BYTES) return false;
  if (offset + entrySize * count > head.byteLength) return false;
  for (let index = 0; index < count; index += 1) {
    if (view.getUint32(offset + index * entrySize, true) === PT_INTERP) return false;
  }
  return true;
}
