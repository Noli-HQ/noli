import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@noli/client-runtime/environment";
import {
  CommandId,
  type EnvironmentId,
  type ProjectId,
  type ThreadId,
} from "@noli/contracts/baseSchemas";
import type { ExecutionTarget } from "@noli/contracts/containers";
import {
  CONTAINER_KEYBINDING_COMMANDS,
  type KeybindingCommand,
  type ResolvedKeybindingsConfig,
} from "@noli/contracts/keybindings";
import { useGT } from "gt-react";
import {
  DownloadIcon,
  ExternalLinkIcon,
  RefreshCwIcon,
  RotateCwIcon,
  SettingsIcon,
} from "lucide-react";
import { useEffect, useEffectEvent } from "react";

import { dispatchCommandPalette } from "../commandPaletteStore";
import { useHandleNewThread } from "../hooks/useHandleNewThread";
import { useThreadRouteRef } from "../hooks/useThreadRouteTarget";
import { resolveThreadActionProjectRef } from "../lib/chatThreadActions";
import { randomUUID } from "../lib/utils";
import { selectActiveRightPanel, useRightPanelStore } from "../rightPanelStore";
import { registerCommands } from "../shortcuts/dispatcher";
import { containerEnvironment } from "../state/containers";
import { useQuietThreadShell } from "../state/entities";
import { useEnvironments } from "../state/environments";
import { primaryServerKeybindingsAtom } from "../state/server";
import { useAtomCommand } from "../state/use-atom-command";
import { ITEM_ICON_CLASS, type CommandPaletteActionItem } from "./CommandPalette.logic";
import {
  type ContainerPaletteAction,
  containerPaletteActions,
} from "./CommandPaletteContainerItems.logic";
import { openContainerDialog } from "./containers/containerDialogStore";
import { openContainerSurface, useOpenContainerSettings } from "./containers/containerNavigation";
import { RUN_IN_GLYPH_CLASS } from "./containers/ContainerStatusGlyph";
import { RunInGlyph } from "./motion/BrailleGlyph";
import { toastManager } from "./ui/toast";

/**
 * Container's palette commands: the thread's own only while it runs in a container, and each only
 * where the machine serves containers and you may do it.
 */
export function useCommandPaletteContainerItems(input: {
  readonly activeThread: {
    readonly environmentId: EnvironmentId;
    readonly id: ThreadId;
    readonly projectId: ProjectId;
    readonly executionTarget?: ExecutionTarget;
  } | null;
}): ReadonlyArray<CommandPaletteActionItem> {
  const gt = useGT();
  const openContainerSettings = useOpenContainerSettings();
  const newThread = useHandleNewThread();
  const { environments } = useEnvironments();
  const serving = environments.filter(
    (environment) =>
      environment.connection.phase === "connected" &&
      environment.serverConfig?.environment.capabilities.containers === true,
  );
  const serves = (environmentId: EnvironmentId) =>
    serving.some((environment) => environment.environmentId === environmentId);
  const thread =
    input.activeThread !== null && serves(input.activeThread.environmentId)
      ? input.activeThread
      : null;
  const environmentId = thread?.environmentId ?? null;
  const canRead = useAtomValue(containerEnvironment.listBlocked.permissionAtom(environmentId));
  const canRestart = useAtomValue(containerEnvironment.restart.permissionAtom(environmentId));
  const canRebuild = useAtomValue(containerEnvironment.rebuild.permissionAtom(environmentId));
  const canImport = useAtomValue(containerEnvironment.importCommits.permissionAtom(environmentId));
  const canPrepareFork = useAtomValue(
    containerEnvironment.prepareHostFork.permissionAtom(environmentId),
  );
  const canFork = useAtomValue(containerEnvironment.forkToHost.permissionAtom(environmentId));
  const restart = useAtomCommand(containerEnvironment.restart, { reportFailure: true });
  const importCommits = useAtomCommand(containerEnvironment.importCommits, {
    reportFailure: true,
  });
  const projectRef = resolveThreadActionProjectRef({
    activeThread: newThread.activeThread ?? undefined,
    activeDraftThread: newThread.activeDraftThread,
    defaultProjectRef: newThread.defaultProjectRef,
    handleNewThread: newThread.handleNewThread,
  });

  const build = (action: ContainerPaletteAction): CommandPaletteActionItem | null => {
    if (action === "settings") {
      return {
        kind: "action",
        value: "action:container-settings",
        shortcutCommand: "container.openSettings",
        title: gt`Open container settings`,
        searchTerms: ["container", "settings", "sites", "folders", "limits", "run in"],
        icon: <SettingsIcon className={ITEM_ICON_CLASS} />,
        run: async () =>
          openContainerSettings(
            thread === null
              ? undefined
              : { environmentId: thread.environmentId, projectId: thread.projectId },
          ),
      };
    }
    if (action === "new-host-thread") {
      return projectRef === null
        ? null
        : {
            kind: "action",
            value: "action:container-new-host-thread",
            shortcutCommand: "container.newHostThread",
            title: gt`New thread on Host`,
            searchTerms: ["new thread", "host", "container", "run in", "xcode"],
            icon: <RunInGlyph state="host" className={RUN_IN_GLYPH_CLASS} />,
            run: async () => {
              await newThread.handleNewThread(projectRef, { executionTarget: "host" });
            },
          };
    }
    if (thread === null) return null;
    const threadRef = scopeThreadRef(thread.environmentId, thread.id);
    switch (action) {
      case "show":
        return {
          kind: "action",
          value: "action:container-show",
          shortcutCommand: "container.show",
          title: gt`Container: show this thread's container`,
          searchTerms: ["container", "panel", "sites", "folders", "ports", "blocked"],
          icon: <RunInGlyph state="container" className={RUN_IN_GLYPH_CLASS} />,
          run: async () => openContainerSurface(threadRef),
        };
      case "restart":
        return {
          kind: "action",
          value: "action:container-restart",
          shortcutCommand: "container.restart",
          title: gt`Container: restart`,
          searchTerms: ["container", "restart", "apply", "settings"],
          icon: <RotateCwIcon className={ITEM_ICON_CLASS} />,
          run: async () => {
            const result = await restart({
              environmentId: thread.environmentId,
              input: { commandId: CommandId.make(randomUUID()), threadId: thread.id },
            });
            if (result._tag === "Success") {
              toastManager.add({ type: "info", title: gt`Restarting container` });
            }
          },
        };
      case "rebuild":
        return {
          kind: "action",
          value: "action:container-rebuild",
          shortcutCommand: "container.rebuild",
          title: gt`Container: rebuild…`,
          searchTerms: ["container", "rebuild", "reset", "home folder"],
          icon: <RefreshCwIcon className={ITEM_ICON_CLASS} />,
          run: async () => openContainerDialog({ kind: "rebuild", threadRef }),
        };
      case "import-commits":
        return {
          kind: "action",
          value: "action:container-import-commits",
          shortcutCommand: "container.importCommits",
          title: gt`Container: import commits`,
          searchTerms: ["container", "import", "commits", "git", "branch"],
          icon: <DownloadIcon className={ITEM_ICON_CLASS} />,
          run: async () => {
            const result = await importCommits({
              environmentId: thread.environmentId,
              input: { commandId: CommandId.make(randomUUID()), threadId: thread.id },
            });
            if (result._tag === "Success") {
              toastManager.add({ type: "info", title: gt`Importing container commits` });
            }
          },
        };
      case "continue-on-host":
        return {
          kind: "action",
          value: "action:container-continue-on-host",
          title: gt`Container: continue on Host…`,
          searchTerms: ["container", "host", "fork", "continue", "xcode"],
          icon: <ExternalLinkIcon className={ITEM_ICON_CLASS} />,
          run: async () => openContainerDialog({ kind: "continue-on-host", threadRef }),
        };
    }
  };

  return containerPaletteActions({
    threadTarget: thread === null ? null : (thread.executionTarget ?? "host"),
    offersHostThread: projectRef !== null && serves(projectRef.environmentId),
    anyMachineServesContainers: serving.length > 0,
    can: {
      read: canRead,
      restart: canRestart,
      rebuild: canRebuild,
      importCommits: canImport,
      continueOnHost: canPrepareFork && canFork,
    },
  }).flatMap((action) => build(action) ?? []);
}

const bindsContainer = (keybindings: ResolvedKeybindingsConfig) =>
  keybindings.some((binding) => binding.command.startsWith("container."));

/**
 * Runs Container's palette commands from keys the user bound to them. Mounted only while one is
 * bound: they have no default keys, and each reads the active thread and every machine.
 */
export function ContainerPaletteShortcuts() {
  const bound = useAtomValue(primaryServerKeybindingsAtom, bindsContainer);
  return bound ? <ContainerShortcutHandlers /> : null;
}

function ContainerShortcutHandlers() {
  const threadRef = useThreadRouteRef();
  const items = useCommandPaletteContainerItems({ activeThread: useQuietThreadShell(threadRef) });
  const runFor = useEffectEvent((command: KeybindingCommand): (() => void) | undefined => {
    const itemCommand = command === "container.togglePanel" ? "container.show" : command;
    const item = items.find((candidate) => candidate.shortcutCommand === itemCommand);
    if (item === undefined) return undefined;
    if (command === "container.togglePanel" && threadRef !== null) {
      const { byThreadKey, close } = useRightPanelStore.getState();
      if (selectActiveRightPanel(byThreadKey, threadRef) === "container") {
        return () => close(threadRef);
      }
    }
    return () => void item.run();
  });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- holds the key handlers in the shortcut dispatcher while mounted
  useEffect(
    () =>
      registerCommands(
        Object.fromEntries(
          CONTAINER_KEYBINDING_COMMANDS.map((command) => [
            command,
            (event: KeyboardEvent) => {
              // Unavailable here (no container, no permission, no thread): the key passes on.
              const run = runFor(command);
              if (run === undefined) return false;
              event.preventDefault();
              event.stopPropagation();
              if (event.repeat) return;
              dispatchCommandPalette({ _tag: "SetOpen", open: false });
              run();
            },
          ]),
        ),
      ),
    [],
  );
  return null;
}
