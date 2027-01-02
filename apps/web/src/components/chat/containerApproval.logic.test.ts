import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerApprovalAnswer, ContainerApprovalDetail } from "@noli/contracts/containers";
import { describe, expect, it } from "vite-plus/test";

import {
  CONNECTION_ANSWER_ORDER,
  FOLDER_ANSWER_ORDER,
  SITE_ANSWER_ORDER,
  resolveContainerApprovalChoices,
} from "./containerApproval.logic";

const allPermitted: Readonly<Record<ContainerApprovalAnswer, boolean>> = {
  decline: true,
  allowThread: true,
  allowProject: true,
  allowRo: true,
  allowRw: true,
};

describe("resolveContainerApprovalChoices", () => {
  it("orders site, folder, and connection choices with the right primary choice", () => {
    const site: ContainerApprovalDetail = {
      _tag: "site",
      host: "registry.npmjs.org",
      port: 443,
      answers: ["allowThread", "allowProject", "decline"],
    };
    expect(resolveContainerApprovalChoices(site, allPermitted)).toEqual({
      answers: SITE_ANSWER_ORDER,
      primaryChoice: "allowThread",
    });

    const folder: ContainerApprovalDetail = {
      _tag: "folder",
      path: "/tmp/shared",
      requestedMode: "ro",
      answers: ["allowRo", "allowRw", "decline"],
    };
    expect(resolveContainerApprovalChoices(folder, allPermitted)).toEqual({
      answers: FOLDER_ANSWER_ORDER,
      primaryChoice: "allowRo",
    });

    const connection: ContainerApprovalDetail = {
      _tag: "connection",
      direction: "outbound",
      targetEnvironmentId: EnvironmentId.make("env-peer"),
      targetEnvironmentLabel: "Build Box",
      targetThreadId: ThreadId.make("thread-db"),
      targetThreadTitle: "Postgres",
      targetPort: 5432,
      ttlMs: 3_600_000,
      expiresAt: "2027-01-01T01:00:00.000Z",
      answers: ["allowThread", "decline"],
    };
    expect(resolveContainerApprovalChoices(connection, allPermitted)).toEqual({
      answers: CONNECTION_ANSWER_ORDER,
      primaryChoice: "allowThread",
    });

    expect(
      resolveContainerApprovalChoices(connection, {
        ...allPermitted,
        allowThread: false,
      }),
    ).toEqual({
      answers: ["decline"],
      primaryChoice: "allowThread",
    });
  });
});
