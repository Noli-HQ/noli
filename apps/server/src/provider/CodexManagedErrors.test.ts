import { assert, it } from "@effect/vitest";
import { classifyCodexManagedError, isCodexRejectedAudioInput } from "./CodexManagedErrors.ts";

it("reads a known code from structured errors and exact turn details", () => {
  const code = "invalid_encrypted_content";
  const response = { error: { code, message: "opaque dummy-sensitive" } };
  for (const value of [
    response,
    JSON.stringify(response),
    { message: "Provider stopped", additionalDetails: code },
    { message: "Provider stopped", additionalDetails: JSON.stringify(response) },
  ]) {
    const failure = classifyCodexManagedError(value);
    assert.strictEqual(failure?.code, code);
    assert.include(failure?.message, "encrypted conversation history");
  }
  assert.isUndefined(classifyCodexManagedError(undefined));
  assert.isUndefined(classifyCodexManagedError({ error: "unknown" }));
  assert.isUndefined(classifyCodexManagedError("subscription_sharing_usage_limit_exceeded"));
});

// regression: #61812 Codex replays an audio_url it rejected as too long on every later turn
it("recognizes Codex rejecting an audio data URL as too long", () => {
  assert.isTrue(
    isCodexRejectedAudioInput({
      code: "other",
      message: JSON.stringify({
        type: "error",
        status: 400,
        error: {
          message:
            "Invalid 'input[11].content[2].audio_url': string too long. Expected a string with maximum length 52428800, but got a string with length 52437814 instead.",
          type: "invalid_request_error",
          param: "input[11].content[2].audio_url",
          code: "string_above_max_length",
        },
      }),
    }),
  );
});
