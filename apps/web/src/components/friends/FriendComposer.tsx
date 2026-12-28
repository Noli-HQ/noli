import { useAtomValue } from "@effect/atom-react";
import type { FriendTarget } from "@noli/client-runtime/state/friends";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { FriendDelivery } from "@noli/contracts/friends";
import {
  GUEST_MESSAGE_MAX_ATTACHMENT_BYTES,
  GUEST_MESSAGE_MAX_ATTACHMENTS,
  GUEST_MESSAGE_MAX_LENGTH,
  GUEST_PENDING_MESSAGE_LIMIT,
  type ThreadGuestShare,
} from "@noli/contracts/guestShare";
import { T, useGT } from "gt-react";
import { XIcon } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { useMediaQuery } from "../../hooks/useMediaQuery";
import { isEditableFocused } from "../../lib/editableFocus";
import { create } from "zustand";
import { composerSubmissionIntentForKey } from "../../composer-logic";
import { useEnvironmentSettings } from "../../hooks/useSettings";
import {
  useHasSoftwareKeyboard,
  useSoftwareKeyboardOpen,
} from "../../hooks/useSoftwareKeyboardOpen";
import { guestBubbleClassName } from "../chat/guestMessageStyle";
import { cn, randomUUID } from "../../lib/utils";
import { useDictationShortcut } from "../../speech/useDictationShortcut";
import { useEnvironmentSpeechInput } from "../../speech/useEnvironmentSpeechInput";
import { friendLocation, friendThreadListed, useFriendAction } from "../../state/friends";
import { useNavigate } from "@tanstack/react-router";
import { workspaceAreaProps } from "../../lib/workspaceFocus";
import { hasActiveVoiceInput } from "../../speech/voiceInputSession";
import { primaryServerKeybindingsAtom } from "../../state/server";
import {
  ComposerPromptEditorTiptap,
  type ComposerPromptEditorHandle,
} from "../ComposerPromptEditorTiptap";
import { EMPTY_COMPOSER_CONTEXT_RECORDS } from "../composerContextPresentation";
import { ComposerAttachButton, ComposerAttachInput } from "../chat/ComposerAttachmentStrip";
import { ComposerPrimaryActions } from "../chat/ComposerPrimaryActions";
import { ComposerDictationLevelPill } from "../chat/ComposerSpeechButton";
import { ComposerVoiceActions } from "../chat/ComposerVoiceActions";
import { ComposerSurface, composerMainSurfaceClassName } from "../chat/ComposerSurface";
import { Button } from "../ui/button";

export function DeliveryRow({
  item,
  environmentId,
  address,
}: {
  item: FriendDelivery;
  environmentId: EnvironmentId;
  address: string;
}) {
  const { act, operate } = useFriendAction(environmentId);
  const gt = useGT();
  const key = { address, shareId: item.shareId, id: item.id };
  const failed = item.status === "failed";
  return (
    <div className="min-w-0 space-y-1 px-2 py-1 text-xs">
      <p className="truncate font-medium">{item.id === "leave" ? gt`Leave` : item.title}</p>
      <p className="text-muted-foreground" role="status">
        {failed || item.status === "unsent" ? gt`Not sent` : gt`Waiting`}
      </p>
      {item.text ? (
        <p className="max-h-24 select-text overflow-y-auto whitespace-pre-wrap wrap-anywhere">
          {item.text}
        </p>
      ) : null}
      {item.files.length ? <p className="truncate">{item.files.join(", ")}</p> : null}
      {failed ? (
        <Button
          size="sm"
          variant="outline"
          disabled={!operate}
          onClick={() => act({ type: "retry", ...key })}
        >
          <T>Retry</T>
        </Button>
      ) : null}
      {failed || item.status === "unsent" ? (
        <Button
          size="sm"
          variant="ghost"
          disabled={!operate}
          onClick={() => act({ type: "discard", ...key })}
        >
          <T>Dismiss</T>
        </Button>
      ) : null}
    </div>
  );
}
const fileData = (file: File) =>
  new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onerror = () => reject(reader.error);
    reader.onload = () => resolve(String(reader.result).split(",")[1] ?? "");
    reader.readAsDataURL(file);
  });
type Draft = { text: string; files: { file: File; id: string }[]; id: string };

const useDrafts = create<ReadonlyMap<string, Draft>>(() => new Map());
const emptyDraft: Draft = { text: "", files: [], id: "" };
const ignore = () => {};

function saveDraft(key: string, draft?: Draft) {
  useDrafts.setState((current) => {
    const next = new Map(current);
    next.delete(key);
    if (draft && (draft.text || draft.files.length)) {
      if (next.size >= 12) {
        for (const candidate of next.keys()) {
          if (hasActiveVoiceInput("friend-" + candidate)) continue;
          next.delete(candidate);
          break;
        }
      }
      next.set(key, draft);
    }
    return next;
  }, true);
}

export function clearFriendDraft(target: FriendTarget) {
  saveDraft(JSON.stringify(target));
}

type Suggestions = ThreadGuestShare["messages"];

export function outstandingDeliveries(
  target: FriendTarget,
  deliveries: readonly FriendDelivery[],
  messages: Suggestions,
) {
  return deliveries.filter(
    (d) =>
      d.shareId === target.shareId &&
      d.id !== "leave" &&
      !messages.some((m) => m.id === target.shareId + ":" + d.id),
  );
}

export function FriendSuggestions({
  target,
  messages,
  deliveries,
  name,
}: {
  target: FriendTarget;
  messages: Suggestions;
  deliveries: readonly FriendDelivery[];
  name: string;
}) {
  const gt = useGT();
  const bubble = (
    id: string,
    text: string,
    files: readonly string[],
    status: "sent" | "dismissed" | "pending",
  ) => (
    <div key={id} className="ms-auto w-fit max-w-[85%]">
      <div
        className={cn(
          "select-text rounded-2xl p-3 text-sm whitespace-pre-wrap wrap-anywhere",
          guestBubbleClassName(status === "pending"),
        )}
      >
        {text}
        {files.length > 0 ? <p className="text-xs">{files.join(", ")}</p> : null}
      </div>
      <p className="mt-1 text-end text-xs text-secondary-label">
        {status === "sent"
          ? gt`Sent`
          : status === "dismissed"
            ? gt`Dismissed`
            : gt`Waiting for ${{ name }}`}
      </p>
    </div>
  );
  return (
    <div className="chat-content-lane space-y-3 py-3" aria-live="polite">
      {messages.map((m) => bubble(m.id, m.text, m.attachments?.map((a) => a.name) ?? [], m.status))}
      {deliveries.map((d) =>
        d.status === "failed" || d.status === "unsent" ? (
          <DeliveryRow
            key={d.id}
            item={d}
            environmentId={target.environmentId}
            address={target.address}
          />
        ) : (
          bubble(target.shareId + ":" + d.id, d.text, d.files, "pending")
        ),
      )}
    </div>
  );
}

export function FriendComposer({
  target,
  away,
  name,
  pending,
  scrollToEndShown,
  onSend,
}: {
  target: FriendTarget;
  away: boolean;
  name: string;
  pending: number;
  scrollToEndShown: boolean;
  onSend: () => void;
}) {
  const gt = useGT();
  const { act, operate } = useFriendAction(target.environmentId);
  const navigate = useNavigate();
  const key = JSON.stringify(target);
  const draft = useDrafts((s) => s.get(key) ?? emptyDraft);
  const [cursor, setCursor] = useState(draft.text.length);
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  const picker = useRef<HTMLInputElement>(null);
  const editor = useRef<ComposerPromptEditorHandle>(null);
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const sendShortcut = useEnvironmentSettings(target.environmentId, (s) => s.sendShortcut);
  const isSoftwareKeyboardOpen = useSoftwareKeyboardOpen();
  const hasSoftwareKeyboard = useHasSoftwareKeyboard();
  const locked = !operate || busy;
  const coarsePointer = useMediaQuery({ pointer: "coarse" });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- match thread entry focus without taking it from sidebar search or opening a phone keyboard
  useEffect(() => {
    if (
      operate &&
      !coarsePointer &&
      !isEditableFocused() &&
      !document.querySelector('[role="dialog"]')
    )
      editor.current?.focusAtEnd();
  }, [operate, coarsePointer]);
  const update = (text: string, files: Draft["files"]) => {
    saveDraft(key, { text, files, id: randomUUID() });
    setFailed(false);
  };
  const ownerKey = "friend-" + key;
  const speechInput = useEnvironmentSpeechInput({
    environmentId: target.environmentId,
    ownerKey,
    disabled: locked,
    label: name,
    readsActivity: false,
    inlineSetup: true,
    cleanup: false,
    persistentDraft: {
      readStoredText: () =>
        friendThreadListed(target) ? (useDrafts.getState().get(key)?.text ?? "") : null,
      commitStoredText: (text) => {
        if (!friendThreadListed(target)) return;
        const { files } = useDrafts.getState().get(key) ?? emptyDraft;
        saveDraft(key, { text, files, id: randomUUID() });
      },
      open: () => void navigate(friendLocation(target)),
    },
    waitForDraft: (signal) => editor.current?.waitForComposition(signal),
    readDraft: () => ({
      text: editor.current?.readSnapshot().value ?? draft.text,
      selection: editor.current?.readSelectionRange() ?? { start: cursor, end: cursor },
    }),
    commitDraft: (text, selection) => {
      editor.current?.requestSelectionRange(text, selection);
      setCursor(selection.end);
      update(text, draft.files);
    },
  });
  const attachmentsLocked = locked || speechInput.freezesEditor;
  const addFiles = (files: File[]) => {
    if (attachmentsLocked || !files.length) return;
    if (draft.files.length + files.length > GUEST_MESSAGE_MAX_ATTACHMENTS) {
      setFailed(true);
      return;
    }
    update(draft.text, [...draft.files, ...files.map((file) => ({ file, id: randomUUID() }))]);
  };
  const shortcut = useDictationShortcut({
    keybindings,
    speech: speechInput,
    disabled: locked,
    menuOpen: false,
    terminalOpen: false,
    modelPickerOpen: false,
  });
  const full = pending >= GUEST_PENDING_MESSAGE_LIMIT;
  const invalid =
    draft.files.length > GUEST_MESSAGE_MAX_ATTACHMENTS ||
    draft.files.reduce((sum, f) => sum + f.file.size, 0) > GUEST_MESSAGE_MAX_ATTACHMENT_BYTES;
  const filesNotice = gt`Choose up to four readable files, 10 MB total.`;
  const notice = away
    ? gt`Not available right now`
    : full
      ? gt`You have three suggestions waiting. The owner needs to send or dismiss one first.`
      : invalid
        ? filesNotice
        : draft.text.length > GUEST_MESSAGE_MAX_LENGTH
          ? gt`Use 4,000 characters or fewer.`
          : null;
  const submit = async (text: string) => {
    const current = useDrafts.getState().get(key) ?? emptyDraft;
    if (
      locked ||
      notice ||
      text.length > GUEST_MESSAGE_MAX_LENGTH ||
      (!text.trim() && !draft.files.length) ||
      current.files !== draft.files ||
      !friendThreadListed(target)
    )
      return;
    setBusy(true);
    try {
      const files = await Promise.all(
        draft.files.map(async ({ file: f }) => ({
          name: f.name,
          mimeType: f.type,
          data: await fileData(f),
        })),
      );
      if (
        await act({
          type: "suggest",
          address: target.address,
          shareId: target.shareId,
          suggestion: { id: current.id || randomUUID(), text, files },
        })
      ) {
        if (useDrafts.getState().get(key) === current) saveDraft(key);
        if (editor.current) onSend();
      }
    } catch {
      setFailed(true);
    } finally {
      setBusy(false);
    }
  };
  const requestSend = () => {
    if (locked || notice || speechInput.preparing) return;
    speechInput.submitAfterDictation((text) => void submit(text));
  };
  return (
    <div {...workspaceAreaProps("composer", 2)} className="chat-composer-lane shrink-0 pt-2 pb-5">
      <ComposerSurface.Shell>
        {(speechInput.state.phase === "recording" ||
          speechInput.state.phase === "transcribing") && (
          <div
            className={cn(
              "pointer-events-none absolute inset-x-0 bottom-full z-20 flex justify-center",
              scrollToEndShown ? "mb-12" : "mb-2",
            )}
          >
            <ComposerDictationLevelPill
              ownerKey={ownerKey}
              live={speechInput.state.phase === "recording"}
            />
          </div>
        )}
        <ComposerSurface.Host>
          <form
            data-chat-composer-form="true"
            onSubmit={(event) => {
              event.preventDefault();
              requestSend();
            }}
            onDragOver={(e) => {
              if (e.dataTransfer.types.includes("Files")) e.preventDefault();
            }}
            onDropCapture={(e) => {
              if (e.dataTransfer.files.length) {
                e.preventDefault();
                e.stopPropagation();
                addFiles(Array.from(e.dataTransfer.files));
              }
            }}
          >
            <ComposerAttachInput ref={picker} onPickFiles={addFiles} />
            <div data-chat-composer-main-surface="true" className={composerMainSurfaceClassName()}>
              <div data-chat-composer-surface="true" className="rounded-2xl">
                <ComposerSurface.Body>
                  {draft.files.length > 0 && (
                    <div className="mb-2 flex max-h-28 flex-wrap gap-1 overflow-y-auto">
                      {draft.files.map(({ file: f, id }) => (
                        <div
                          key={id}
                          className="flex min-w-0 items-center gap-1 rounded-md bg-muted ps-2 text-xs"
                        >
                          <span className="truncate">{f.name}</span>
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon-xs"
                            disabled={attachmentsLocked}
                            aria-label={gt`Remove ${{ name: f.name }}`}
                            onClick={() =>
                              update(
                                draft.text,
                                draft.files.filter((item) => item.id !== id),
                              )
                            }
                          >
                            <XIcon />
                          </Button>
                        </div>
                      ))}
                    </div>
                  )}
                  <ComposerPromptEditorTiptap
                    editorRef={editor}
                    draftKey={ownerKey}
                    value={draft.text}
                    cursor={cursor}
                    contextRecords={EMPTY_COMPOSER_CONTEXT_RECORDS}
                    skills={[]}
                    disabled={locked || speechInput.freezesEditor}
                    literalText
                    ariaLabel={gt`Suggest a message`}
                    placeholder={gt`Suggest a message to ${{ name }}`}
                    onChange={(text, next, _expanded, _adjacent, _ids, changed) => {
                      setCursor(next);
                      if (changed) update(text, draft.files);
                    }}
                    onPaste={(event) => {
                      if (event.clipboardData.files.length) {
                        event.preventDefault();
                        addFiles(Array.from(event.clipboardData.files));
                      }
                    }}
                    onCommandKeyDown={(key, event) => {
                      if (
                        key !== "Enter" ||
                        composerSubmissionIntentForKey({
                          event,
                          keybindings,
                          context: {},
                          isSoftwareKeyboardOpen,
                          hasSoftwareKeyboard,
                          isDraftThread: false,
                          sendShortcut,
                          prompt: draft.text,
                        }) !== "foreground"
                      )
                        return false;
                      event.preventDefault();
                      requestSend();
                      return true;
                    }}
                  />
                  {notice || failed ? (
                    <p role="status" className="mt-2 text-xs text-secondary-label">
                      {notice ?? filesNotice}
                    </p>
                  ) : null}
                </ComposerSurface.Body>
                <ComposerSurface.Footer>
                  <fieldset disabled={attachmentsLocked}>
                    <ComposerAttachButton onOpenPicker={() => picker.current?.click()} />
                  </fieldset>
                  <div
                    data-chat-composer-actions="right"
                    className="relative flex min-w-0 flex-1 items-center justify-end gap-2"
                  >
                    <ComposerPrimaryActions
                      compact={false}
                      canOperateThread={operate}
                      pendingAction={null}
                      isRunning={false}
                      canInterrupt={false}
                      isSendBusy={busy}
                      preserveComposerFocusOnPointerDown
                      voiceInputActive={speechInput.blocksSubmission}
                      submitLabel={gt`Send to ${{ name }}`}
                      sendDisabledReason={
                        notice ?? (speechInput.preparing ? gt`Preparing voice input` : null)
                      }
                      isEnvironmentUnavailable={false}
                      isPreparingWorktree={false}
                      hasSendableContent={
                        !!draft.text.trim() ||
                        draft.files.length > 0 ||
                        speechInput.blocksSubmission
                      }
                      onPreviousPendingQuestion={ignore}
                      onInterrupt={ignore}
                    >
                      <ComposerVoiceActions
                        speechInput={speechInput}
                        dictationDisabled={locked}
                        dictationShortcutLabel={shortcut}
                      />
                    </ComposerPrimaryActions>
                  </div>
                </ComposerSurface.Footer>
              </div>
            </div>
          </form>
        </ComposerSurface.Host>
      </ComposerSurface.Shell>
    </div>
  );
}
