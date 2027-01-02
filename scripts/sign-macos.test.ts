import { expect, it } from "vite-plus/test";

import { withHelperIdentities } from "./sign-macos.ts";

it("signs only the bundled helpers under their own identifiers with the hardened runtime", () => {
  const options = withHelperIdentities({
    app: "/build/Noli.app",
    optionsForFile: () => ({ entitlements: "/inherit.plist", additionalArguments: ["--deep"] }),
  });
  const context = { platform: "darwin" } as const;

  for (const [name, identifier] of [
    ["noli-mesh", "codes.noli.mesh"],
    ["noli-container-broker", "codes.noli.container-broker"],
  ]) {
    expect(
      options.optionsForFile?.(`/build/Noli.app/Contents/Resources/mesh/${name}`, context),
    ).toEqual({
      entitlements: "/inherit.plist",
      hardenedRuntime: true,
      additionalArguments: ["--deep", "--identifier", identifier],
    });
  }
  expect(options.optionsForFile?.("/build/Noli.app/Contents/MacOS/Noli", context)).toEqual({
    entitlements: "/inherit.plist",
    additionalArguments: ["--deep"],
  });
});
