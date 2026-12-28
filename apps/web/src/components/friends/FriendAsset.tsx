import type { FriendTarget } from "@noli/client-runtime/state/friends";
import type { TurnItemId } from "@noli/contracts/baseSchemas";
import type { FriendAssetInput } from "@noli/contracts/friends";
import type { OrchestrationV2TurnItem } from "@noli/contracts/orchestrationV2";
import { imageMimeTypeFromBytes } from "@noli/shared/image";
import { chatMarkdownImageSources } from "@noli/shared/markdownPipeline";
import { useState, useEffect, useRef } from "react";
import { T, useGT } from "gt-react";
import { friends } from "../../state/friends";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { HtmlRenderDocument } from "../files/BrowserDocumentFrame";

type Asset = {
  target: FriendTarget;
  kind: (typeof FriendAssetInput.Type)["kind"];
  source: string;
  itemId: TurnItemId;
  name: string;
};
export function FriendAsset({ target, itemId, kind, source, name }: Asset) {
  const gt = useGT();
  const read = useAtomCommand(friends.asset, { label: "shared attachment", reportFailure: false });
  const [asset, setAsset] = useState<{ url: string; type: string } | null>(null);
  const [loading, setLoading] = useState(false);
  const [failed, setFailed] = useState(false);
  const request = useRef<AbortController | null>(null);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- release the blob and cancel a pending read when its timeline row unmounts
  useEffect(
    () => () => {
      request.current?.abort();
      if (asset) URL.revokeObjectURL(asset.url);
    },
    [asset],
  );
  const show = async () => {
    setLoading(true);
    setFailed(false);
    const controller = new AbortController();
    request.current = controller;
    const { environmentId, address, shareId } = target;
    const result = await read(
      { environmentId, input: { address, shareId, itemId, kind, source } },
      { signal: controller.signal },
    );
    if (controller.signal.aborted) return;
    setLoading(false);
    if (result._tag !== "Success" || !result.value.chunks.length) {
      setFailed(true);
      return;
    }
    try {
      const { chunks: parts, mimeType } = result.value;
      const media =
        /^(?:audio|video)\/[a-z0-9.+-]+$/.test(mimeType) &&
        (kind === "reply" || kind === "attachment");
      const type =
        kind === "visual"
          ? "text/html"
          : (imageMimeTypeFromBytes(parts[0]!) ?? (media ? mimeType : "application/octet-stream"));
      if (type === "application/octet-stream" && kind !== "attachment") {
        setFailed(true);
        return;
      }
      const url = URL.createObjectURL(new Blob(parts, { type }));
      setAsset({ type, url });
    } catch {
      setFailed(true);
    }
  };
  if (!asset)
    return (
      <Button variant="outline" size="sm" onClick={show} disabled={loading}>
        {failed ? (
          gt`File not shared`
        ) : loading ? (
          gt`Loading…`
        ) : (
          <span className="truncate">{name}</span>
        )}
      </Button>
    );
  return (
    <div className="max-w-full space-y-1">
      {kind === "visual" ? (
        <div className="h-96 w-full">
          <HtmlRenderDocument title={name} src={asset.url} />
        </div>
      ) : asset.type.startsWith("video/") ? (
        <video
          aria-label={name}
          className="max-h-96 max-w-full"
          controls
          preload="metadata"
          src={asset.url}
        />
      ) : asset.type.startsWith("audio/") ? (
        <audio
          aria-label={name}
          className="max-w-full"
          controls
          preload="metadata"
          src={asset.url}
        />
      ) : asset.type.startsWith("image/") ? (
        <img className="max-h-96 max-w-full rounded-lg object-contain" src={asset.url} alt={name} />
      ) : null}
      {kind !== "visual" ? (
        <a className="text-xs underline" href={asset.url} download={name}>
          {name}
        </a>
      ) : null}
      <Button variant="ghost" size="sm" onClick={() => setAsset(null)}>
        <T>Close</T>
      </Button>
    </div>
  );
}
export function FriendMedia({
  item,
  target,
}: {
  item: OrchestrationV2TurnItem;
  target: FriendTarget;
}) {
  const gt = useGT();
  if (item.type === "dynamic_tool" && item.viewedImagePath)
    return (
      <FriendAsset
        target={target}
        itemId={item.id}
        kind="viewed"
        source=""
        name={gt`Viewed image`}
      />
    );
  if (
    item.type !== "user_message" &&
    item.type !== "assistant_message" &&
    item.type !== "user_input_request"
  )
    return null;
  const attachments =
    item.type === "user_input_request"
      ? Object.values(item.questionAnswer?.attachmentsByQuestionId ?? {}).flat()
      : item.attachments;
  const sources =
    item.type === "assistant_message" && !item.streaming && item.text.length < 120000
      ? chatMarkdownImageSources(item.text).filter((s) => !/^https?:|^data:/i.test(s))
      : [];
  return (
    <>
      {attachments?.map((file) => (
        <FriendAsset
          key={file.id}
          target={target}
          itemId={item.id}
          kind="attachment"
          source={file.id}
          name={file.name}
        />
      ))}
      {[...new Set(sources)].map((source) => (
        <FriendAsset
          key={source}
          target={target}
          itemId={item.id}
          kind="reply"
          source={source}
          name={source.split("/").at(-1) ?? gt`Image`}
        />
      ))}
    </>
  );
}
