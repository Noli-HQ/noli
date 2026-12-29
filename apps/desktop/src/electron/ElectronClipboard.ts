import * as HostProcess from "@noli/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Electron from "electron";

import { isWaylandSession } from "../snapShot/snapShot.ts";

class ClipboardWriteError extends Schema.TaggedError<ClipboardWriteError>()("ClipboardWriteError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return "Could not write to the clipboard.";
  }
}

class ClipboardUnfocusedError extends Schema.TaggedError<ClipboardUnfocusedError>()(
  "ClipboardUnfocusedError",
  {},
) {
  override get message(): string {
    return "Noli lost focus before the image was copied. Copy it again.";
  }
}

type ClipboardFormats = ConstructorParameters<typeof Electron.ClipboardItem>[0];

const OWN_COPY_FORMAT = 'electron application/osclipboard;format="application/x-noli-copy"';

export const windowFocused = Effect.callback<void>((resume) => {
  if (Electron.BrowserWindow.getFocusedWindow()) return resume(Effect.void);
  const onFocus = () => resume(Effect.void);
  Electron.app.once("browser-window-focus", onFocus);
  return Effect.sync(() => Electron.app.removeListener("browser-window-focus", onFocus));
});

const windowBlurred = Effect.callback<void>((resume) => {
  if (!Electron.BrowserWindow.getFocusedWindow()) return resume(Effect.void);
  const onBlur = () => resume(Effect.void);
  Electron.app.once("browser-window-blur", onBlur);
  return Effect.sync(() => Electron.app.removeListener("browser-window-blur", onBlur));
});

// Electron 43 on Intel Macs has a synchronous clipboard and no ClipboardItem.
const attempt = <A>(evaluate: () => A | PromiseLike<A>) =>
  Effect.tryPromise({
    try: async () => evaluate(),
    catch: (cause) => new ClipboardWriteError({ cause }),
  });

export const writeClipboardText = (text: string) =>
  attempt(() => Electron.clipboard.writeText(text));

const MAC_FILE_URL = "public.file-url";

export const hasClipboardFile = attempt(() =>
  Electron.clipboard.has(
    typeof Electron.ClipboardItem === "function" ? "text/uri-list" : MAC_FILE_URL,
  ),
).pipe(Effect.orElseSucceed(() => true));

const write = (formats: ClipboardFormats) =>
  attempt(() => Electron.clipboard.write([new Electron.ClipboardItem(formats)]));

const isWayland = Effect.gen(function* () {
  return isWaylandSession(yield* HostProcess.Platform, yield* HostProcess.Environment);
});

let latestWrite = 0;

/**
 * Electron learns late that the focus is gone, and encoding an image takes long enough to lose it,
 * so a write that started focused can still be dropped. Chromium then answers every paste with it.
 */
const releaseDroppedWrite = Effect.fn("ElectronClipboard.releaseDroppedWrite")(function* (
  formats: ClipboardFormats,
  current: number,
) {
  if (Option.isNone(yield* windowBlurred.pipe(Effect.timeoutOption("1 second")))) return;
  yield* windowFocused;
  const hasOwnCopy = attempt(() => Electron.clipboard.has(OWN_COPY_FORMAT));
  if (current !== latestWrite || !(yield* hasOwnCopy)) return;
  // Only after Chromium gives up its claim does it show what the compositor holds. If that is not
  // this copy, the write was dropped and another app's copy must stay. X11 has no such second view,
  // but there another app's copy ends the claim by itself.
  if (Electron.app.commandLine.getSwitchValue("ozone-platform") === "wayland") {
    Electron.clipboard.clear();
    if (!(yield* hasOwnCopy)) return;
  }
  if (current === latestWrite) yield* write(formats);
});

/**
 * Wayland compositors silently drop a clipboard write from an app without the keyboard focus, and
 * wlroots ones also drop it from XWayland. Chromium still believes it owns the clipboard, so Noli
 * then pastes the dropped copy over anything copied later in another app.
 */
const writeFocused = Effect.fn("ElectronClipboard.writeFocused")(function* (
  formats: ClipboardFormats,
) {
  const current = ++latestWrite;
  const ownCopy = { ...formats, [OWN_COPY_FORMAT]: "1" };
  yield* write(ownCopy);
  yield* releaseDroppedWrite(ownCopy, current).pipe(
    Effect.catch((error) => Effect.logWarning("Could not check a clipboard write.", error)),
    Effect.forkDetach,
  );
});

/** Waits for the focus on Wayland, since a file can take minutes to download. */
export const writeClipboardFile = Effect.fn("ElectronClipboard.writeFile")(function* (
  formats: ClipboardFormats & { "text/uri-list": string },
) {
  if (typeof Electron.ClipboardItem !== "function") {
    return yield* attempt(() => {
      const { clipboard } = Electron;
      if (!("writeBuffer" in clipboard) || typeof clipboard.writeBuffer !== "function") {
        throw new Error("File clipboard unavailable");
      }
      clipboard.writeBuffer(MAC_FILE_URL, Buffer.from(formats["text/uri-list"]));
    });
  }
  if (!(yield* isWayland)) return yield* write(formats);
  yield* windowFocused;
  yield* writeFocused(formats);
});

/** Fails without the focus on Wayland: a late write would replace what was copied since. */
export const writeClipboardPng = Effect.fn("ElectronClipboard.writePng")(function* (
  png: Uint8Array,
) {
  if (typeof Electron.ClipboardItem !== "function") {
    return yield* attempt(() => {
      const { clipboard } = Electron;
      if (!("writeImage" in clipboard) || typeof clipboard.writeImage !== "function") {
        throw new Error("Image clipboard unavailable");
      }
      const image = Electron.nativeImage.createFromBuffer(
        Buffer.from(png.buffer, png.byteOffset, png.byteLength),
      );
      if (image.isEmpty()) throw new Error("Could not decode clipboard image");
      clipboard.writeImage(image);
    });
  }
  const formats = { "image/png": new Blob([Uint8Array.from(png)], { type: "image/png" }) };
  if (!(yield* isWayland)) return yield* write(formats);
  if (!Electron.BrowserWindow.getFocusedWindow()) return yield* new ClipboardUnfocusedError();
  yield* writeFocused(formats);
});
