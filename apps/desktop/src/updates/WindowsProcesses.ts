/**
 * Ends every process that runs from one folder, found by full path through kernel32: a name would
 * also match a separate `noli.exe`, and PowerShell may not be allowed. Each handle stays open until
 * its process has ended, so a reused id is never touched.
 */
import * as NodeModule from "node:module";

import { windowsPathKey } from "./WindowsInstall.ts";

const KERNEL32 = "noli-update-kernel32";
const TH32CS_SNAPPROCESS = 0x2;
// PROCESSENTRY32W on 64-bit Windows: th32ProcessID at 8.
const PROCESS_ENTRY_SIZE = 568;
const PROCESS_TERMINATE = 0x0001;
const PROCESS_QUERY_LIMITED_INFORMATION = 0x1000;
const SYNCHRONIZE = 0x00100000;
const MAX_PATH_CHARS = 32_768;
const WAIT_OBJECT_0 = 0;
const END_TIMEOUT_MS = 10_000;

type Ffi = typeof import("ffi-rs");
type FfiType = Ffi["DataType"][keyof Ffi["DataType"]];

/** Load it before asar handling is turned off: `ffi-rs` is read through the app's archive. */
export function loadKernel32(): Ffi {
  const ffi = NodeModule.createRequire(__filename)("ffi-rs") as Ffi;
  ffi.open({ library: KERNEL32, path: "kernel32.dll" });
  return ffi;
}

/** Ends the processes whose program is below `folder`, except this one. False when one stays. */
export function endProcessesIn({ DataType, load }: Ffi, folder: string): boolean {
  const call = (
    funcName: string,
    retType: FfiType,
    params: ReadonlyArray<bigint | number | Buffer>,
  ) =>
    load({
      library: KERNEL32,
      funcName,
      retType,
      paramsType: params.map((value) =>
        typeof value === "bigint"
          ? DataType.BigInt
          : typeof value === "number"
            ? DataType.U32
            : DataType.U8Array,
      ),
      paramsValue: [...params],
    } as Parameters<typeof load>[0]) as bigint | number;
  const close = (handle: bigint) => call("CloseHandle", DataType.I32, [handle]);

  const snapshot = call("CreateToolhelp32Snapshot", DataType.BigInt, [
    TH32CS_SNAPPROCESS,
    0,
  ]) as bigint;
  if (snapshot === 0n || snapshot === -1n) return false;
  const pids: Array<number> = [];
  try {
    const entry = Buffer.alloc(PROCESS_ENTRY_SIZE);
    entry.writeUInt32LE(PROCESS_ENTRY_SIZE, 0);
    for (
      let more = call("Process32FirstW", DataType.I32, [snapshot, entry]);
      more !== 0;
      more = call("Process32NextW", DataType.I32, [snapshot, entry])
    ) {
      pids.push(entry.readUInt32LE(8));
    }
  } finally {
    close(snapshot);
  }

  const prefix = `${windowsPathKey(folder)}\\`;
  let ended = true;
  for (const pid of pids) {
    if (pid === 0 || pid === process.pid) continue;
    const access = SYNCHRONIZE | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION;
    const handle = call("OpenProcess", DataType.BigInt, [access, 0, pid]) as bigint;
    // Another user's or a protected process: not one of this per-user install's.
    if (handle === 0n) continue;
    try {
      const path = Buffer.alloc(MAX_PATH_CHARS * 2);
      const chars = Buffer.alloc(4);
      chars.writeUInt32LE(MAX_PATH_CHARS);
      if (call("QueryFullProcessImageNameW", DataType.I32, [handle, 0, path, chars]) === 0) {
        continue;
      }
      const program = path.toString("utf16le", 0, chars.readUInt32LE() * 2);
      if (!windowsPathKey(program).startsWith(prefix)) continue;
      call("TerminateProcess", DataType.I32, [handle, 1]);
      ended &&=
        call("WaitForSingleObject", DataType.U32, [handle, END_TIMEOUT_MS]) === WAIT_OBJECT_0;
    } finally {
      close(handle);
    }
  }
  return ended;
}

const MB_ICONWARNING = 0x30;
const MB_SETFOREGROUND = 0x10000;

/** A plain Windows message, for when there is no app left to show one. Returns once it is closed. */
export function showWindowsMessage({ DataType, load, open }: Ffi, title: string, text: string) {
  open({ library: "noli-update-user32", path: "user32.dll" });
  load({
    library: "noli-update-user32",
    funcName: "MessageBoxW",
    retType: DataType.I32,
    paramsType: [DataType.BigInt, DataType.WString, DataType.WString, DataType.U32],
    paramsValue: [0n, text, title, MB_ICONWARNING | MB_SETFOREGROUND],
  } as Parameters<typeof load>[0]);
}
