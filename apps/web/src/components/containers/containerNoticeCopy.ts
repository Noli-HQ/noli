import type { ContainerEngineIssueKind } from "@noli/contracts/containers";
import { mSource, msg } from "gt-react";

import type { MessageResolver } from "../../i18n/messages";
import type { ContainerNotice } from "./runIn.logic";

function engineIssueText(
  issue: ContainerEngineIssueKind,
  machine: string,
  resolve: MessageResolver,
): string {
  switch (issue) {
    case "docker_stopped":
      return resolve(msg`Docker isn't running on ${{ machine }}.`);
    case "docker_missing":
      return resolve(msg`Docker isn't installed on ${{ machine }}.`);
    case "rootless_docker":
      return resolve(msg("This Docker engine doesn't support Noli's shared folders."));
    case "windows_containers":
      return resolve(
        msg`Docker on ${{ machine }} is set to Windows containers. Switch it to Linux containers.`,
      );
    case "broker_error":
      return resolve(msg`Noli's container service isn't responding on ${{ machine }}.`);
  }
}

/**
 * Whether a started thread goes on by itself once the problem is over. Noli only watches for a
 * stopped Docker to start again; every other engine problem needs the user.
 */
export function waitsForDocker(notice: ContainerNotice): boolean {
  return notice.kind === "engine" && notice.phase === "thread" && notice.issue === "docker_stopped";
}

/** What a container notice says, in the composer's banner and when it refuses a send. */
export function containerNoticeText(
  notice: ContainerNotice,
  machine: string,
  resolve: MessageResolver = mSource,
): string {
  switch (notice.kind) {
    case "machine_unsupported":
      return resolve(msg`${{ machine }} doesn't support containers yet.`);
    case "needs_git":
      return resolve(msg("Containers need a Git project."));
    case "engine":
      return waitsForDocker(notice)
        ? resolve(msg`Waiting for Docker on ${{ machine }}.`)
        : engineIssueText(notice.issue, machine, resolve);
    case "account":
      return resolve(msg`${{ account: notice.names.join(", ") }} can't run in a container yet.`);
    case "needs_rebuild":
      return resolve(msg("Noli couldn't reconnect to this container. Rebuild it to continue."));
    case "pending_restart":
      return resolve(msg("Container settings changed. Restart to apply them."));
  }
}
