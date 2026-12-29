import type { useEnvironmentSpeechInput } from "../../speech/useEnvironmentSpeechInput";
import { ComposerSpeechControls, ComposerSpeechNotice } from "./ComposerSpeechButton";
import { VoiceInputSetup } from "./VoiceInputSetup";

export function ComposerVoiceActions({
  speechInput,
  dictationDisabled,
  dictationShortcutLabel,
}: {
  speechInput: ReturnType<typeof useEnvironmentSpeechInput>;
  dictationDisabled: boolean;
  dictationShortcutLabel: string | null;
}) {
  const speechDownload = speechInput.state.phase === "idle" ? (speechInput.download ?? null) : null;
  // Another draft's recording dims this mic in place, so the footer keeps its width.
  const showMic = speechInput.available || speechDownload || speechInput.busyElsewhere;
  const speechControls =
    showMic || speechInput.state.phase === "error" ? (
      <>
        <ComposerSpeechNotice
          state={speechInput.state}
          download={speechDownload}
          disabled={
            dictationDisabled ||
            (!speechInput.available && speechInput.state.errorAction !== "settings")
          }
          onStart={() => void speechInput.start()}
          onCancel={() => speechInput.cancel()}
          onCancelDownload={() => void speechInput.setup.cancelDownload()}
          onSkipPostProcessing={() => speechInput.skipPostProcessing()}
        />
        {showMic ? (
          <ComposerSpeechControls
            floatingStatus
            download={speechDownload}
            state={speechInput.state}
            shortcutLabel={dictationShortcutLabel}
            rawAudio={speechInput.rawAudio}
            disabled={dictationDisabled || speechInput.busyElsewhere}
            onStart={() => void speechInput.start()}
            onPrewarm={speechInput.prewarm}
            onStop={() => void speechInput.stop()}
            onCancel={() => speechInput.cancel()}
            onSkipPostProcessing={() => speechInput.skipPostProcessing()}
          />
        ) : null}
      </>
    ) : null;

  return (
    <>
      {speechControls}
      <VoiceInputSetup
        environmentId={speechInput.transcriptionEnvironmentId}
        open={speechInput.setup.open}
        step={speechInput.setup.step}
        status={speechInput.status}
        model={speechInput.setup.model}
        language={speechInput.setup.language}
        downloading={speechInput.setup.downloading}
        error={speechInput.setup.error}
        onOpenChange={speechInput.setup.setOpen}
        onRetryCatalog={speechInput.setup.retryCatalog}
        onDownload={() => void speechInput.setup.download()}
        onCancelDownload={() => void speechInput.setup.cancelDownload()}
        onStartRecording={() => void speechInput.setup.startRecording()}
      />
    </>
  );
}
