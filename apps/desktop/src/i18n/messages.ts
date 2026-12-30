import { resolveLocale } from "@noli/client-runtime/locales";
import * as Effect from "effect/Effect";
import { setLocale } from "gt-i18n";

import * as ElectronApp from "../electron/ElectronApp.ts";
import { DEFAULT_LOCALE, SUPPORTED_LOCALES } from "./gt.ts";

export { m, onLocaleChange } from "./gt.ts";

/** Activates the saved `language` client setting; "system" follows the OS language order. */
export const applyLanguage = Effect.fn("desktop.i18n.applyLanguage")(function* (language: string) {
  const electronApp = yield* ElectronApp.ElectronApp;
  const locale = resolveLocale(
    language,
    yield* electronApp.preferredSystemLanguages,
    SUPPORTED_LOCALES,
    DEFAULT_LOCALE,
  );
  // GT keeps the latest of two overlapping switches and only notifies listeners of a change.
  yield* Effect.promise(() => setLocale(locale));
});
