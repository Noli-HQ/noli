import { describe, expect, it } from "vite-plus/test";
import type { ModelCapabilities } from "@noli/contracts/model";
import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";

import {
  applyClaudePromptEffortPrefix,
  buildExplicitProviderOptionSelectionsFromDescriptors,
  createModelCapabilities,
  createModelSelection,
  getProviderOptionDescriptors,
  readCustomModelEntries,
  modelSelectionsEqual,
  pickModelSelection,
  withImplicitFastModeDefault,
  closedBrand,
  formatModelSlugName,
  formatOptionIdLabel,
  modelMaker,
  modelNameWithoutContextSize,
  resolveSelectableModel,
  withModelLabels,
} from "./model.ts";

const codexCaps: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [
    {
      id: "reasoningEffort",
      label: "Reasoning",
      type: "select",
      options: [
        { id: "xhigh", label: "Extra High" },
        { id: "high", label: "High", isDefault: true },
      ],
      currentValue: "high",
    },
    {
      id: "fastMode",
      label: "Fast Mode",
      type: "boolean",
    },
  ],
});

describe("descriptor helpers", () => {
  it("builds dispatch options only from explicit selections", () => {
    const descriptors = getProviderOptionDescriptors({
      caps: codexCaps,
      selections: [{ id: "fastMode", value: true }],
    });

    expect(buildExplicitProviderOptionSelectionsFromDescriptors(descriptors, undefined)).toBe(
      undefined,
    );
    expect(
      buildExplicitProviderOptionSelectionsFromDescriptors(descriptors, [
        { id: "fastMode", value: true },
      ]),
    ).toEqual([{ id: "fastMode", value: true }]);
  });

  it("dispatches an old Ultracode effort as Extra High with the Ultracode toggle", () => {
    const legacy = [{ id: "effort", value: "ultracode" }];
    const descriptors = getProviderOptionDescriptors({
      caps: createModelCapabilities({
        optionDescriptors: [
          {
            id: "effort",
            label: "Reasoning",
            type: "select",
            options: [
              { id: "high", label: "High", isDefault: true },
              { id: "xhigh", label: "Extra High" },
            ],
          },
          { id: "ultracode", label: "Ultracode", type: "boolean" },
        ],
      }),
      selections: legacy,
    });

    expect(buildExplicitProviderOptionSelectionsFromDescriptors(descriptors, legacy)).toEqual([
      { id: "effort", value: "xhigh" },
      { id: "ultracode", value: true },
    ]);
  });

  it("compares complete model selections independent of option ordering", () => {
    const left = createModelSelection(ProviderInstanceId.make("codex"), "gpt-5.4", [
      { id: "reasoningEffort", value: "high" },
      { id: "fastMode", value: true },
    ]);
    const reordered = createModelSelection(ProviderInstanceId.make("codex"), "gpt-5.4", [
      { id: "fastMode", value: true },
      { id: "reasoningEffort", value: "high" },
    ]);

    expect(modelSelectionsEqual(left, reordered)).toBe(true);
    expect(
      modelSelectionsEqual(left, {
        ...reordered,
        options: [
          { id: "fastMode", value: true },
          { id: "reasoningEffort", value: "medium" },
        ],
      }),
    ).toBe(false);
    expect(modelSelectionsEqual(left, { ...reordered, model: "gpt-5.5" })).toBe(false);
  });

  it("keeps the options when the current model is picked again", () => {
    const codex = ProviderInstanceId.make("codex");
    const current = createModelSelection(codex, "gpt-5.4", [
      { id: "reasoningEffort", value: "high" },
    ]);

    expect(pickModelSelection(current, codex, "gpt-5.4")).toBe(current);
    expect(pickModelSelection(current, codex, "gpt-5.5")).toEqual({
      instanceId: "codex",
      model: "gpt-5.5",
    });
    expect(pickModelSelection(current, ProviderInstanceId.make("codex_work"), "gpt-5.4")).toEqual({
      instanceId: "codex_work",
      model: "gpt-5.4",
    });
    expect(pickModelSelection(null, codex, "gpt-5.4")).toEqual({
      instanceId: "codex",
      model: "gpt-5.4",
    });
  });
});

describe("applyClaudePromptEffortPrefix", () => {
  it("keeps slash commands intact when ultrathink is selected", () => {
    expect(applyClaudePromptEffortPrefix("/compact", "ultrathink")).toBe("/compact");
    expect(applyClaudePromptEffortPrefix(" /compact keep recent errors ", "ultrathink")).toBe(
      "/compact keep recent errors",
    );
    expect(applyClaudePromptEffortPrefix(" /review src/model.ts ", "ultrathink")).toBe(
      "/review src/model.ts",
    );
    expect(applyClaudePromptEffortPrefix("/security-review", "ultrathink")).toBe(
      "/security-review",
    );
    expect(applyClaudePromptEffortPrefix("/plugin:skill run", "ultrathink")).toBe(
      "/plugin:skill run",
    );
    expect(applyClaudePromptEffortPrefix("/deploy.prod to staging", "ultrathink")).toBe(
      "/deploy.prod to staging",
    );
  });

  it("keeps the first line's indentation when more lines follow", () => {
    const fragment = '    if ready:\n        print("go")';
    expect(applyClaudePromptEffortPrefix(`\n${fragment}\n\n`, null)).toBe(fragment);
    expect(applyClaudePromptEffortPrefix(fragment, "ultrathink")).toBe(`Ultrathink:\n${fragment}`);
    expect(applyClaudePromptEffortPrefix("  /compact\n  keep errors", "ultrathink")).toBe(
      "/compact\n  keep errors",
    );
    expect(applyClaudePromptEffortPrefix("\r\n  a:\r\n    b\r\n", null)).toBe("  a:\r\n    b");
    expect(applyClaudePromptEffortPrefix("  one line  ", null)).toBe("one line");
  });

  it("still adds the ultrathink prefix to ordinary prompts", () => {
    expect(applyClaudePromptEffortPrefix("Investigate this failure", "ultrathink")).toBe(
      "Ultrathink:\nInvestigate this failure",
    );
    expect(applyClaudePromptEffortPrefix("/home/theo/app.ts crashed on load", "ultrathink")).toBe(
      "Ultrathink:\n/home/theo/app.ts crashed on load",
    );
  });
});

describe("readCustomModelEntries", () => {
  const capabilities: ModelCapabilities = {
    optionDescriptors: [
      {
        id: "effort",
        label: "Reasoning",
        type: "select",
        options: [{ id: "high", label: "High", isDefault: true }],
        currentValue: "high",
      },
    ],
  };

  it("resolves bare slugs and entries, trimming and deduplicating on slug", () => {
    expect(
      readCustomModelEntries([
        " bare ",
        { slug: "named", name: " Named ", capabilities },
        "bare",
        { slug: "named", name: "Second" },
        "",
        { name: "no slug" },
        42,
      ]),
    ).toEqual([
      { slug: "bare", name: "bare", capabilities: null },
      { slug: "named", name: "Named", capabilities },
    ]);
  });
});

describe("withImplicitFastModeDefault", () => {
  // regression: #2981 a remembered Fast mode choice must survive the implicit default on new chats
  it("injects fastMode false only when the model exposes fastMode and no selection exists", () => {
    const caps = createModelCapabilities({
      optionDescriptors: [{ id: "fastMode", label: "Fast", type: "boolean", currentValue: true }],
    });

    expect(withImplicitFastModeDefault(caps, undefined)).toEqual([
      { id: "fastMode", value: false },
    ]);
    expect(withImplicitFastModeDefault(caps, [{ id: "fastMode", value: true }])).toEqual([
      { id: "fastMode", value: true },
    ]);
  });
});

describe("modelMaker", () => {
  it.each([
    ["mistral-5-nano", "mistral"],
    ["opencode/devstral-2:free", "mistral"],
    ["labs-devstral-small-2512", "mistral"],
    ["openrouter/Qwen/Qwen3-32B", "qwen"],
    ["codeqwen:7b", "qwen"],
    ["qwen.qwen3-coder-480b-v1:0", "qwen"],
    ["us.deepseek.r1-v1:0", "deepseek"],
    ["noli-1/dory-2-128k", "nvidia"],
    ["nvidia/Llama-3.1-Nemotron-70B-Instruct-HF", "nvidia"],
    ["meta-llama/Meta-Llama-3.1-8B-Instruct", "meta"],
    ["zai-org-glm-5", "zai"],
    ["gateway/kimi-k3[1m]", "moonshot"],
    ['["gateway","kimi-k3[1m]"]', "moonshot"],
    ["mistral.pixtral-large-2502-v1:0", "mistral"],
    ["gpt-oss:20b", "openai"],
    // Families named by an everyday word.
    ["agnes-2.5-pro-alpha", "agnes"],
    ["agnes-proxy", null],
    ["command-proxy", null],
    ["step-by-step", null],
    ["ring-finger", null],
    ["flux-operator", null],
    ["phi-proxy", null],
    ["meta-qwen-proxy", null],
    ["custom-k3", null],
    ["acme-kimi-256k", null],
    ["k3[1m]", "moonshot"],
    [`${"meta-".repeat(1000)}qwen3`, null],
    // A fine-tune shows the maker of the model it names, with its version, after its own name.
    ["Huihui-Qwen3.8-27B-abliterated-GGUF", "qwen"],
    ["bartowski/LiquidAI_LFM2.5-1.2B-Instruct-GGUF", "liquid"],
    ["open-qwen3", "qwen"],
    ["my-qwen-proxy", null],
    ["labs-deepseek-chat", null],
    ['["opencode-go","deepseek-v4.1-flash"]', "deepseek"],
    // The model's own maker, not the one it was distilled from, nor the provider's name.
    ["deepseek-ai/DeepSeek-R1-Distill-Qwen-32B", "deepseek"],
    // Nothing in the name, so the path says it, unless it is a host or a closed brand.
    ["nvidia/LocateAnything-9-3B", "nvidia"],
    ["mistral/other-model", "mistral"],
    ["fireworks/other-model-9", null],
    ["openai/gpt-98", null],
    ["openai-gpt-98-synthetic", null],
    ["Huihui-gpt-oss-20b-abliterated", "openai"],
    ["CohereLabs/tiny-aya-global", "cohere"],
    ["openai/auto", null],
    ["qwenish-2", null],
    ["mistralproxy", null],
    ["my-mistral-7b", "mistral"],
    ["claude-opus-5-6", null],
    ["", null],
  ])("reads %s as %s", (id, maker) => {
    expect(modelMaker(id)).toBe(maker);
  });
});

describe("closedBrand", () => {
  it.each([
    ["claude-synthetic-98", "claude"],
    ['["router","claude-synthetic-98[1m]"]', "claude"],
    ["us.anthropic.claude-synthetic-98-v1:0", "claude"],
    ["openai/o98-mini", "gpt"],
    ["gpt-oss-20b", null],
    ["openai/o98:high", "gpt"],
    ["foo-o1-7b", null],
    ["gpt-j:6b", null],
    ["gpt-2", null],
    ["japanese-gpt-neox-3.6b", null],
    ["dory-2", null],
  ])("reads %s as %s", (id, brand) => {
    expect(closedBrand(id)).toBe(brand);
  });
});

describe("modelNameWithoutContextSize", () => {
  it.each([
    ["tencent/mistral-5-nano-256k", "tencent/Mistral 5 Nano 256K", "tencent/Mistral 5 Nano"],
    ["moonshotai/kimi-k3-256k", "MoonshotAI: Kimi K3 256K", "MoonshotAI: Kimi K3"],
    ["dory-2-128k", "My Dory 2 128K", "My Dory 2 128K"],
    ["mistral-5-nano-256k", "Mistral 5 Nano 256k", "Mistral 5 Nano"],
    ['["gateway","kimi-k3-256k"]', "Kimi K3 256K", "Kimi K3"],
    ["k3[1m]", "Kimi K3 1M", "Kimi K3"],
    ["", "Synthetic", "Synthetic"],
    ["auto", "Auto", "Auto"],
    ["claude-synthetic-98[1m]", "Claude Synthetic 98 1M", "Claude Synthetic 98 1M"],
  ])("names %s, listed as %s, %s", (slug, name, expected) => {
    expect(modelNameWithoutContextSize({ slug, name })).toBe(expected);
  });

  it("keeps a typed name that reads like the label", () => {
    const typed = { slug: "dory-2-128k", name: "Dory 2 128K", isCustom: true };
    expect(modelNameWithoutContextSize(typed)).toBe("Dory 2 128K");
  });
});

describe("resolveSelectableModel", () => {
  const provider = ProviderDriverKind.make("opencode");
  const options = [
    { slug: "ollama/qwen3:32b", name: "Qwen3 32B" },
    { slug: "opencode/deepseek-v4", name: "DeepSeek V4" },
  ];

  it("still finds a model by the bare id its label replaced", () => {
    expect(resolveSelectableModel(provider, "qwen3:32b", options)).toBe("ollama/qwen3:32b");
    expect(resolveSelectableModel(provider, "qwen3-32b", options)).toBeNull();
    // Offered by two providers, whose names stay raw because they would read alike.
    const twice = ["ollama", "groq"].map((id) => ({
      slug: `${id}/qwen3:32b`,
      name: "qwen3:32b",
    }));
    expect(resolveSelectableModel(provider, "qwen3:32b", twice)).toBeNull();
    // Names match in any case, so ids must too, or a capital would bring the list order back.
    expect(resolveSelectableModel(provider, "QWEN3:32B", twice)).toBeNull();
    expect(resolveSelectableModel(provider, "qwen3:32b", twice.toReversed())).toBeNull();
  });

  it("never moves an id that names its provider to another one", () => {
    expect(resolveSelectableModel(provider, "deepseek/deepseek-v4", options)).toBeNull();
  });
});

describe("model labels", () => {
  it.each([
    ["ultra-long", "Ultra Long"],
    ["daybreakGreen", "Daybreak Green"],
  ])("labels the unlisted option %s as %s", (id, label) => {
    expect(formatOptionIdLabel(id)).toBe(label);
  });

  it.each([
    ["claude-synthetic-98-7", "Claude Synthetic 98.7"],
    ["claude-synthetic-98-20990101", "Claude Synthetic 98"],
    ["claude-synthetic-98-7@20990101", "Claude Synthetic 98.7"],
    ["claude-98-7-synthetic[1m]", "Claude 98.7 Synthetic[1m]"],
    ["anthropic/claude-synthetic-98.7", "Claude Synthetic 98.7"],
    ["proxy-2/gpt-98.1-synthetic", "proxy-2/GPT-98.1 Synthetic"],
    ["GPT-98.1-Synthetic", "GPT-98.1 Synthetic"],
    ["gemini-98.1-flash-lite", "Gemini 98.1 Flash Lite"],
    ["kimi-k98", "Kimi K98"],
    ["gpt-synthetic-latest", "gpt-synthetic-latest"],
    ["GPT-98 Synthetic-mini", "GPT-98 Synthetic-mini"],
    ["my-proxy-98", "My Proxy 98"],
    // Makers whose models run through other providers.
    ["mistral-5-nano", "Mistral 5 Nano"],
    ["mistral/mistral-large-latest", "Mistral Large Latest"],
    ["mistralai/Mistral-7B-Instruct-v0.3", "Mistral 7B Instruct V0.3"],
    ["mistral-small-2503", "Mistral Small 2503"],
    ["open-mixtral-8x22b", "Open Mixtral 8x22B"],
    ["Qwen/Qwen3-32B", "Qwen3 32B"],
    ["qwen3-coder-480b-a35b-instruct", "Qwen3 Coder 480B A35B Instruct"],
    ["qwen2.5-coder:0.5b", "Qwen2.5 Coder 0.5B"],
    ["qwen3:8b-instruct-q4_K_M", "Qwen3 8B Instruct Q4_K_M"],
    ["qwen3", "Qwen3"],
    ["qwen3-vl-235b", "Qwen3 VL 235B"],
    ["qwen-max", "Qwen Max"],
    ["qwen-plus-2025-07-28:thinking", "Qwen Plus 2025-07-28 Thinking"],
    ["qwq-32b", "QwQ 32B"],
    ["openrouter/qwen/qwen3-32b", "openrouter/Qwen3 32B"],
    ["deepseek-v3.2", "DeepSeek V3.2"],
    ["deepseek-ai/DeepSeek-V3.1", "DeepSeek V3.1"],
    ["deepseek-r1-0528:free", "DeepSeek R1 0528 Free"],
    ["deepseek-ocr", "DeepSeek OCR"],
    ["deepseek-chat", "DeepSeek Chat"],
    ["proxy-2/mistral-5-nano", "proxy-2/Mistral 5 Nano"],
    ["qwen.qwen3-coder-480b-v1:0", "Qwen3 Coder 480B"],
    ["us.deepseek.r1-v1:0", "DeepSeek R1"],
    ["dory-2-128k", "Dory 2"],
    ["Agnes-AI/Agnes-3.1-Flash-42B-A4B", "Agnes 3.1 Flash 42B A4B"],
    ["agnes3.1-flash:42b", "Agnes 3.1 Flash 42B"],
    ["mistral-5-nano-256k", "Mistral 5 Nano"],
    ["phi-3-mini-4k-instruct", "Phi 3 Mini Instruct"],
    // Not a context size: a thinking budget, and a model's own size.
    ["minimax-m1-80k", "MiniMax M1 80K"],
    ["minimaxai-minimax-m1-80k", "MiniMax M1 80K"],
    ["minimax-m1-40k-256k", "MiniMax M1 40K"],
    ["granite-98-32b", "Granite 98 32B"],
    ["newmodel-12-27b-it", "Newmodel 12 27B IT"],
    ["TinyStories-8M", "TinyStories 8M"],
    ["step-128k", "Step 128K"],
    ["k3[1m]", "Kimi K3"],
    ["Huihui-ai-Qwen3.8-27B", "Huihui Ai Qwen3.8 27B"],
    ["newmodel-3-2025-07-28", "Newmodel 3 2025-07-28"],
    ["gemma-3-270m", "Gemma 3 270M"],
    ["nvidia/NVIDIA-Nemotron-Labs-Dory2.0-4B-BF16", "Dory 2.0 4B BF16"],
    ["llama3.1:8b", "Llama 3.1 8B"],
    ["google/gemma-3n-e4b-it:free", "Gemma 3n E4B IT Free"],
    ["zai/glm-4.5v", "GLM 4.5V"],
    // Another maker in front is the host.
    ["tencent/glm-5.1", "tencent/GLM 5.1"],
    ["accounts/fireworks/models/llama-v3p3-70b-instruct", "fireworks/Llama V3.3 70B Instruct"],
    ["internlm/internlm2_5-7b-chat", "InternLM2.5 7B Chat"],
    ["qwen3:8b-q4_0", "Qwen3 8B Q4_0"],
    ["command-a-03-2025", "Command A 03-2025"],
    ["k3.1-pro", "Kimi K3.1 Pro"],
    ["Sao10K/L3.3-70B-Euryale-v2.3", "Sao10K/Llama 3.3 70B Euryale V2.3"],
    ["black-forest-labs/flux_2-klein-4b", "FLUX 2 Klein 4B"],
    ["mistralproxy-2", "Mistralproxy 2"],
    ["my-mistral-7b", "My Mistral 7B"],
    ["Huihui-Qwen3.8-27B-abliterated", "Huihui Qwen3.8 27B Abliterated"],
    ["newmodel-3-27b-it", "Newmodel 3 27B IT"],
    ["microsoft/newmodel-3", "Newmodel 3"],
    // Without a version it may be a router, an alias or a setting.
    ["auto", "auto"],
    ["my-router", "my-router"],
    ["us.anthropic.claude-synthetic", "us.anthropic.claude-synthetic"],
  ])("labels %s as %s", (id, label) => {
    expect(formatModelSlugName(id)).toBe(label);
  });

  it("keeps the user's names, and raw ids that would read alike within one backend", () => {
    const model = (name: string, extra: { isCustom?: boolean; subProvider?: string } = {}) => ({
      name,
      isCustom: false,
      ...extra,
    });
    const names = (models: ReadonlyArray<ReturnType<typeof model>>) =>
      withModelLabels(models).map(({ name }) => name);

    expect(names([model("gpt-98", { isCustom: true }), model("grok-98")])).toEqual([
      "gpt-98",
      "Grok 98",
    ]);
    expect(names([model("gpt-98"), model("openai/gpt-98"), model("GPT-98")])).toEqual([
      "gpt-98",
      "openai/gpt-98",
      "GPT-98",
    ]);
    expect(
      names([model("gpt-98", { subProvider: "A" }), model("gpt-98", { subProvider: "B" })]),
    ).toEqual(["GPT-98", "GPT-98"]);
    // A date is part of the name, so a dated release never hides the undated one's.
    expect(names([model("qwen-plus"), model("qwen-plus-2025-07-28")])).toEqual([
      "Qwen Plus",
      "Qwen Plus 2025-07-28",
    ]);
    const reserved = withModelLabels(
      [model("qwen3-coder", { subProvider: "A" }), model("qwen3-max")],
      ["qwen3 Coder"],
    );
    expect(reserved.map(({ name }) => name)).toEqual(["qwen3-coder", "Qwen3 Max"]);
    // A reported name that its id does not hold stays, so threads that use it still find the model.
    const legacy = { ...model("legacy-3"), slug: "router/other-8b" };
    expect(withModelLabels([legacy])).toEqual([legacy]);
    // The models to pick from always show it.
    expect(names([model("mistral-5-nano"), model("mistral-5-nano-256k")])).toEqual([
      "Mistral 5 Nano",
      "Mistral 5 Nano 256K",
    ]);
    const clean = [model("Claude Synthetic 98")];
    expect(withModelLabels(clean)).toBe(clean);
  });
});
