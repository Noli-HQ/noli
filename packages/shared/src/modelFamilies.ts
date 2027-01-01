/** What providers and repositories call each maker. Next to its family's name these say it twice. */
const MAKER_IDS = {
  abacus: "abacusai",
  adept: "adept",
  agentica: "agentica-org|agentica",
  agnes: "agnes-ai|agnesai|agnes",
  ai2: "allenai",
  ai21: "ai21labs|ai21",
  ai9Stars: "ai9stars",
  aionLabs: "aion-labs",
  alephAlpha: "aleph-alpha",
  alicanKiraz: "alicankiraz0",
  amazon: "amazon",
  apodex: "apodex",
  apple: "apple",
  arcee: "arcee-ai|arcee",
  athMaas: "ath-maas|aidc-ai",
  autoTrust: "autotrust",
  baai: "baai",
  baichuan: "baichuan-inc|baichuan",
  baidu: "baidu",
  bigcode: "bigcode",
  bigScience: "bigscience",
  bilgem: "bilgem-ai",
  bioMistral: "biomistral",
  blackForestLabs: "black-forest-labs",
  blackfrost: "blackfrost-ai|freakyskittle",
  bsc: "bsc-lt",
  bytedance: "bytedance-seed|bytedance-research|bytedance",
  cactus: "cactus-compute",
  cadence: "abhisheke203",
  causalLm: "causallm",
  caveman: "caveman-so",
  chatDoc: "chatdoc",
  chroma: "chromadb",
  cisco: "fdtn-ai",
  cjvt: "cjvt",
  cloudflare: "cloudflare",
  cognitiveComputations: "cognitivecomputations|dphn",
  cohere: "c4ai|cohereforai|coherelabs|cohere",
  databricks: "databricks",
  datalab: "datalab-to",
  deepCogito: "deepcogito",
  deepGrove: "deepgrove",
  deepseek: "deepseek-ai|deepseek",
  defog: "defog",
  dendrite: "dendriteholdings",
  diffuspace: "diffuspace",
  dotsStudio: "dots-studio|rednote-hilab",
  edge0: "edge0",
  eleutherAi: "eleutherai",
  elorian: "elorian-labs|elorianai|elorian",
  empero: "empero-ai",
  epfl: "epfl-llm",
  essentialAi: "essentialai",
  fastino: "fastino",
  fermion: "fermionresearch",
  finalBench: "final-bench",
  fireworks: "fireworks-ai|fireworks",
  flashLabs: "flashlabs",
  fractal: "fractalairesearch",
  generalReasoning: "generalreasoning",
  gnani: "gnani",
  google: "google",
  gptOmni: "gpt-omni",
  gryphe: "gryphe",
  gsaiMl: "gsai-ml",
  h2oAi: "h2oai",
  hCompany: "hcompany",
  hemmingway: "hemmingwayai",
  huawei: "huawei|pangu",
  huggingFace: "huggingfacetb|huggingfaceswarms|huggingfacebio",
  huihui: "huihui-ai",
  humain: "humain-ai|humain",
  ibm: "ibm-granite|ibm-research|ibm",
  idea: "idea-research",
  ifm: "llm360|ifm|mbzuai",
  inclusionAi: "inclusionai",
  inferenceNet: "inference-net",
  infiX: "infix-ai",
  intel: "intel",
  internLm: "internlm|opengvlab",
  internScience: "internscience",
  iQuest: "iquestlab",
  j4n4: "j4n4",
  jackrong: "jackrong",
  jetBrains: "jetbrains",
  jina: "jinaai|jina-ai",
  joshuaSwarren: "joshuaswarren",
  kakao: "kakaocorp",
  katanemo: "katanemo",
  kt: "k-intelligence|kt",
  kwaipilot: "kwaipilot",
  lg: "lgai-exaone",
  lightOn: "lightonai",
  liquid: "liquidai|liquid",
  llamaIndex: "llamaindex",
  llava: "llava-hf|liuhaotian",
  llmJp: "llm-jp",
  llmsForAll: "llmsforall",
  lmsys: "lmsys",
  longcat: "meituan-longcat|meituan",
  loyalAi: "loyalai",
  lumine: "lumineresearch",
  maincode: "maincode",
  marinara: "marinaraspaghetti",
  maxwell: "maxwell-model",
  menlo: "menlo|janhq",
  meta: "meta-llama|meta-models|meta",
  microsoft: "microsoft",
  migtissera: "migtissera",
  mindLab: "mindlab|mindai",
  minimax: "minimaxai|minimax",
  mistral: "mistralai|mistral",
  mixedbread: "mixedbread-ai|mixedbread",
  mlabonne: "mlabonne",
  monkeyOcr: "echo840",
  moondream: "moondream|vikhyatk",
  moonshot: "moonshotai|moonshot|kimi",
  morph: "morph",
  motif: "motif-technologies",
  multimodalArt: "m-a-p",
  multiverse: "multiversecomputingcai|multiversecomputing",
  namaa: "namaa-space",
  nanbeige: "nanbeige",
  nanonets: "nanonets",
  naver: "naver-hyperclovax",
  nexa: "nexaai",
  nexAgi: "nex-agi",
  nexusflow: "nexusflow",
  nl2sh: "thorodinson246",
  nomic: "nomic-ai",
  nous: "nousresearch",
  novaSky: "novasky-ai",
  numina: "project-numina|ai-mo",
  nvidia: "nvidia",
  observerx: "0bserverx",
  occ: "occ-ai",
  omAiLab: "om-ai-lab",
  omniGen: "omnigen2",
  openai: "openai|openai-community",
  openBmb: "openbmb",
  openChat: "openchat",
  openDataLab: "opendatalab",
  openHands: "all-hands|openhands",
  openLm: "openlm-research",
  orcaRouter: "orcarouter",
  ornith: "ornith-ai|ornith",
  osaurus: "osaurusai",
  particle: "particle-ai|particle",
  peculiarRagdoll: "peculiar-ragdoll",
  perceptron: "perceptronai|perceptron",
  perplexity: "perplexity-ai|perplexity",
  phind: "phind",
  ponzles: "ponzles",
  poolside: "poolside",
  preferredNetworks: "pfnet",
  primeIntellect: "prime-?intellect",
  prismMl: "prism-ml",
  pygmalion: "pygmalionai",
  qihoo360: "qihoo360",
  qmd: "tobil",
  quantCartel: "quant-cartel|rawr-x3",
  qvac: "qvac",
  qwen: "qwen|alibaba",
  radixArk: "radixark",
  rakuten: "rakuten",
  raxcore: "raxcore-dev",
  readyArt: "readyart",
  recursive: "recursive",
  reducto: "reducto",
  reflection: "reflection-ai|reflection",
  reka: "rekaai|reka",
  relace: "relace",
  replit: "replit",
  repressedMouse: "eas00000n",
  rhymes: "rhymes-ai",
  ricursive: "ricursive-ai|ricursiveai",
  rinna: "rinna",
  rio: "prefeitura-rio",
  riverAi: "riverai-org|river",
  rwkv: "rwkv",
  sabiCap: "sabicap",
  sakana: "sakanaai|sakana",
  salesforce: "salesforce-sovereign-intelligence|salesforce",
  sambaNova: "sambanovasystems|sambanova",
  sandflow: "sandflow",
  sapient: "sapientinc",
  sarvam: "sarvamai|sarvam",
  sauers: "sauers",
  sber: "ai-sage|sberbank-ai|ai-forever",
  scarletKc: "scarletkc",
  sciPhi: "sciphi",
  seaAiLab: "sail",
  senseNova: "sensenova",
  serviceNow: "servicenow-ai|servicenow",
  shisa: "shisa-ai",
  simpleScaling: "simplescaling",
  skTelecom: "skt",
  skunkworks: "skunkworksai",
  skywork: "skywork",
  slm4all: "slm4all",
  snowflake: "snowflake",
  soofi: "soofi-project",
  sophosympatheia: "sophosympatheia",
  sparkLlm: "xhtoken",
  speakLeash: "speakleash",
  stability: "stabilityai",
  stanford: "stanford-crfm",
  starVector: "starvector",
  stepfun: "stepfun-ai|stepfun",
  subquadratic: "subquadratic",
  superwhisper: "superwhisper",
  supraLabs: "supralabs",
  swissAi: "swiss-ai|apertus-ai",
  syzygy: "syzygyresearch",
  tencent: "tencent",
  tesslate: "tesslate",
  theDrummer: "thedrummer",
  thinkingMachines: "thinkingmachines",
  thirdIntelligence: "third-intelligence|studioyebisu-ship-it",
  thomsonReuters: "thomsonreuters",
  tii: "tiiuae",
  tiiny: "tiiny|powerinfer",
  tinyLlama: "tinyllama",
  tinyStories: "roneneldan",
  together: "togethercomputer",
  tomLab: "tomg-group-umd",
  triadParty: "triadparty",
  trillion: "trillionlabs",
  uer: "uer",
  upstage: "upstage",
  utterProject: "utter-project",
  venice: "venice",
  webAi: "webai-official",
  weibo: "weiboai",
  whiteRabbitNeo: "whiterabbitneo|deephat",
  writer: "writer",
  xai: "xai-org|x-?ai",
  xiaomi: "xiaomimimo|xiaomi",
  xingChen: "xingchen-agi|teleai",
  xlnet: "xlnet",
  yandex: "yandex",
  yi: "01-ai",
  yuyao: "yuyaotechnology",
  zai: "zai-org|z-?ai|zhipuai|zhipu|thudm",
  zyphra: "zyphra",
} as const;

export type ModelMaker = keyof typeof MAKER_IDS;

interface ModelFamily {
  readonly maker: ModelMaker;
  readonly name: string;
  /** What an id calls the family, as a pattern. A word with other uses also names what follows. */
  readonly id: string;
  /** The maker writes the version onto the name: Qwen3, LFM2.5. */
  readonly joinsVersion?: true;
  /** Too short to mean the family inside another model's name. */
  readonly alone?: true;
}

/** Families whose models run through other providers, so an id is all that names them. */
const MODEL_FAMILIES: ReadonlyArray<ModelFamily> = [
  // Built on, or named after, another maker's family: these come before it.
  { maker: "nvidia", id: "(?:nemotron-labs-)?dory", name: "Dory" },
  { maker: "nvidia", id: "(?:meta-)?llama(?=-[\\w.-]*nemotron)", name: "Llama" },
  { maker: "nvidia", id: "mistral-nemotron", name: "Mistral Nemotron" },
  { maker: "nvidia", id: "nemotron", name: "Nemotron" },
  { maker: "nvidia", id: "cosmos(?=-(?:reason|nemotron|\\d))", name: "Cosmos" },
  { maker: "nous", id: "nous-hermes|hermes(?=-?\\d)", name: "Hermes" },
  { maker: "nous", id: "deephermes", name: "DeepHermes" },
  { maker: "perplexity", id: "r1(?=-1776)", name: "R1" },

  { maker: "mistral", id: "ministral", name: "Ministral" },
  { maker: "mistral", id: "magistral", name: "Magistral" },
  { maker: "mistral", id: "devstral", name: "Devstral" },
  { maker: "mistral", id: "codestral", name: "Codestral" },
  { maker: "mistral", id: "mathstral", name: "Mathstral" },
  { maker: "mistral", id: "mixtral", name: "Mixtral" },
  { maker: "mistral", id: "pixtral", name: "Pixtral" },
  { maker: "mistral", id: "voxtral", name: "Voxtral" },
  { maker: "mistral", id: "nemochonk", name: "NemoChonk" },
  // Last of its own, or Bedrock's `mistral.pixtral-large` would be one of these.
  { maker: "mistral", id: "mistral", name: "Mistral" },
  { maker: "qwen", id: "qwen", name: "Qwen", joinsVersion: true },
  { maker: "qwen", id: "codeqwen", name: "CodeQwen", joinsVersion: true },
  { maker: "qwen", id: "qwq", name: "QwQ" },
  { maker: "qwen", id: "qvq", name: "QVQ" },
  { maker: "qwen", id: "tongyi-deepresearch", name: "Tongyi DeepResearch" },
  { maker: "deepseek", id: "deepseek", name: "DeepSeek" },
  { maker: "deepseek", id: "janus(?=-(?:pro|\\d))", name: "Janus" },
  { maker: "moonshot", id: "kimi", name: "Kimi" },
  // Kimi's own coding plan leaves the family out.
  {
    maker: "moonshot",
    id: "k(?=3(?:\\.\\d)?(?:-|:|$))",
    name: "Kimi K",
    joinsVersion: true,
    alone: true,
  },
  { maker: "moonshot", id: "moonlight(?=-\\d)", name: "Moonlight" },
  { maker: "zai", id: "glm", name: "GLM" },
  { maker: "zai", id: "chatglm", name: "ChatGLM", joinsVersion: true },
  { maker: "zai", id: "codegeex", name: "CodeGeeX", joinsVersion: true },
  { maker: "zai", id: "autoglm", name: "AutoGLM" },
  { maker: "zai", id: "cogvlm", name: "CogVLM", joinsVersion: true },
  { maker: "minimax", id: "minimax", name: "MiniMax" },
  { maker: "xiaomi", id: "mimo", name: "MiMo" },
  { maker: "xiaomi", id: "xiaomi-ocr", name: "Xiaomi OCR" },
  { maker: "stepfun", id: "step(?=-?\\d)", name: "Step" },
  { maker: "tencent", id: "hunyuan", name: "Hunyuan" },
  { maker: "tencent", id: "hy(?=-?\\d|-mt)", name: "Hy", joinsVersion: true },
  { maker: "baidu", id: "ernie", name: "ERNIE" },
  { maker: "baidu", id: "paddleocr", name: "PaddleOCR" },
  { maker: "bytedance", id: "seed(?=-(?:\\d|oss|coder))", name: "Seed" },
  { maker: "bytedance", id: "ui-tars", name: "UI-TARS" },
  { maker: "inclusionAi", id: "ling(?=-(?:\\d|flash|mini|lite|plus|max))", name: "Ling" },
  { maker: "inclusionAi", id: "ring(?=-(?:\\d|flash|mini|lite|plus|max))", name: "Ring" },
  { maker: "inclusionAi", id: "lingsante", name: "LingSante" },
  { maker: "longcat", id: "longcat", name: "LongCat" },
  { maker: "kwaipilot", id: "kat(?=-(?:\\d|coder|dev))", name: "KAT" },
  { maker: "skywork", id: "skywork", name: "Skywork" },
  { maker: "internLm", id: "internlm", name: "InternLM", joinsVersion: true },
  { maker: "internLm", id: "internvl", name: "InternVL", joinsVersion: true },
  { maker: "internLm", id: "intern(?=-s\\d)", name: "Intern" },
  { maker: "openBmb", id: "minicpm", name: "MiniCPM", joinsVersion: true },
  { maker: "baichuan", id: "baichuan", name: "Baichuan" },
  { maker: "nanbeige", id: "nanbeige", name: "Nanbeige", joinsVersion: true },
  { maker: "yi", id: "yi(?=-(?:\\d|large|lightning|medium|coder|vl)|:|$)", name: "Yi" },
  { maker: "baai", id: "bge", name: "BGE" },
  { maker: "baai", id: "aquila", name: "Aquila", joinsVersion: true },
  { maker: "huawei", id: "openpangu", name: "openPangu" },
  { maker: "huawei", id: "pangu(?=-(?:\\d|pro|embedded))", name: "Pangu" },
  { maker: "senseNova", id: "sensenova", name: "SenseNova" },
  { maker: "openDataLab", id: "mineru", name: "MinerU", joinsVersion: true },
  { maker: "nexAgi", id: "nex(?=-(?:n\\d|ic|agi))", name: "Nex" },
  { maker: "radixArk", id: "daisyrose", name: "DaisyRose" },
  { maker: "mindLab", id: "macaron", name: "Macaron" },

  { maker: "openai", id: "gpt-oss", name: "GPT-OSS" },
  { maker: "openai", id: "whisper(?=-(?:tiny|base|small|medium|large))", name: "Whisper" },
  { maker: "google", id: "gemma", name: "Gemma" },
  { maker: "google", id: "codegemma", name: "CodeGemma" },
  { maker: "google", id: "medgemma", name: "MedGemma" },
  { maker: "google", id: "diffusiongemma", name: "DiffusionGemma" },
  { maker: "google", id: "shieldgemma", name: "ShieldGemma" },
  { maker: "google", id: "paligemma", name: "PaliGemma" },
  { maker: "google", id: "embeddinggemma", name: "EmbeddingGemma" },
  { maker: "google", id: "translategemma", name: "TranslateGemma" },
  { maker: "google", id: "functiongemma", name: "FunctionGemma" },
  { maker: "google", id: "txgemma", name: "TxGemma" },
  { maker: "google", id: "t5gemma", name: "T5Gemma" },
  { maker: "google", id: "recurrentgemma", name: "RecurrentGemma" },
  { maker: "google", id: "flan-t5", name: "Flan-T5" },
  { maker: "meta", id: "llama", name: "Llama" },
  { maker: "meta", id: "code-?llama", name: "Code Llama" },
  // Community models shorten it: `L3.3-70B-Euryale-v2.3`.
  { maker: "meta", id: "l(?=3(?:\\.\\d)?-(?:\\d+b|\\w+-\\d+b))", name: "Llama", alone: true },
  { maker: "meta", id: "muse(?=-(?:glimmer|spark-open))", name: "Muse" },
  { maker: "microsoft", id: "phi(?=-?\\d|:|$)", name: "Phi" },
  { maker: "microsoft", id: "wizardlm", name: "WizardLM" },
  { maker: "microsoft", id: "wizardcoder", name: "WizardCoder" },
  { maker: "microsoft", id: "orca(?=-(?:mini|\\d))", name: "Orca" },
  { maker: "microsoft", id: "bitnet", name: "BitNet" },
  { maker: "microsoft", id: "fara(?=-\\d)", name: "Fara" },
  { maker: "microsoft", id: "mai-ds", name: "MAI-DS" },
  { maker: "apple", id: "openelm", name: "OpenELM" },
  { maker: "apple", id: "diffucoder", name: "DiffuCoder" },
  { maker: "apple", id: "fastvlm", name: "FastVLM" },
  { maker: "ibm", id: "granite", name: "Granite" },
  { maker: "ibm", id: "smoldocling", name: "SmolDocling" },
  { maker: "amazon", id: "ergo(?=-(?:\\d|gguf|uncensored)|$)", name: "Ergo" },
  { maker: "cohere", id: "command(?=-(?:a|r|r7b|light|nightly)(?:-|:|$))", name: "Command" },
  { maker: "cohere", id: "tiny-aya", name: "Tiny Aya" },
  { maker: "cohere", id: "aya", name: "Aya" },
  { maker: "cohere", id: "north(?=-(?:mini|small)-)", name: "North" },
  { maker: "ai2", id: "olmo", name: "Olmo" },
  { maker: "ai2", id: "olmoe", name: "OLMoE" },
  { maker: "ai2", id: "olmocr", name: "olmOCR" },
  { maker: "ai2", id: "molmo", name: "Molmo" },
  { maker: "thinkingMachines", id: "inkling", name: "Inkling" },
  { maker: "reflection", id: "beam(?=-(?:\\d|contributor|free)|:|$)", name: "Beam" },
  { maker: "arcee", id: "trinity(?=-(?:nano|mini|large))", name: "Trinity" },
  { maker: "poolside", id: "laguna", name: "Laguna" },
  { maker: "primeIntellect", id: "intellect(?=-\\d)", name: "INTELLECT" },
  { maker: "essentialAi", id: "rnj", name: "Rnj" },
  { maker: "liquid", id: "lfm", name: "LFM", joinsVersion: true },
  { maker: "reka", id: "reka", name: "Reka" },
  { maker: "deepCogito", id: "cogito", name: "Cogito" },
  { maker: "serviceNow", id: "apriel", name: "Apriel" },
  { maker: "snowflake", id: "(?:snowflake-)?arctic(?=-(?:instruct|embed))", name: "Arctic" },
  { maker: "databricks", id: "dbrx", name: "DBRX" },
  { maker: "databricks", id: "dolly(?=-v)", name: "Dolly" },
  { maker: "databricks", id: "mpt(?=-\\d)", name: "MPT" },
  { maker: "salesforce", id: "sov-omni", name: "SOV Omni" },
  { maker: "salesforce", id: "xgen", name: "XGen" },
  { maker: "salesforce", id: "xlam", name: "xLAM" },
  { maker: "huggingFace", id: "smollm", name: "SmolLM", joinsVersion: true },
  { maker: "huggingFace", id: "smolvlm", name: "SmolVLM", joinsVersion: true },
  { maker: "huggingFace", id: "zephyr(?=-(?:\\d|orpo)|:|$)", name: "Zephyr" },
  { maker: "huggingFace", id: "idefics", name: "Idefics", joinsVersion: true },
  { maker: "bigcode", id: "starcoder", name: "StarCoder", joinsVersion: true },
  { maker: "stability", id: "stablelm", name: "StableLM" },
  { maker: "stability", id: "stable-code", name: "Stable Code" },
  { maker: "stability", id: "stable-diffusion", name: "Stable Diffusion" },
  {
    maker: "blackForestLabs",
    id: "flux(?=[._-]?[1-3](?!\\d)|-(?:schnell|dev|pro|kontext|krea))",
    name: "FLUX",
  },
  { maker: "openChat", id: "openchat", name: "OpenChat" },
  { maker: "rwkv", id: "rwkv", name: "RWKV" },
  { maker: "eleutherAi", id: "gpt-neox", name: "GPT-NeoX" },
  { maker: "eleutherAi", id: "gpt-neo", name: "GPT-Neo" },
  { maker: "eleutherAi", id: "gpt-j", name: "GPT-J" },
  { maker: "eleutherAi", id: "pythia(?=-\\d)", name: "Pythia" },
  { maker: "bigScience", id: "bloomz", name: "BLOOMZ" },
  { maker: "bigScience", id: "bloom(?=-\\d|$)", name: "BLOOM" },
  { maker: "lmsys", id: "vicuna", name: "Vicuna" },
  { maker: "llava", id: "llava", name: "LLaVA" },
  { maker: "nous", id: "openhermes", name: "OpenHermes" },
  {
    maker: "cognitiveComputations",
    id: "dolphin(?=-?(?:\\d|mistral|mixtral|llama|phi|qwen))",
    name: "Dolphin",
  },
  { maker: "venice", id: "venice(?=-uncensored)", name: "Venice" },
  { maker: "menlo", id: "jan(?=-(?:nano|v\\d))", name: "Jan" },
  {
    maker: "jina",
    id: "jina(?=-(?:v\\d|embed|rerank|clip|colbert|vlm|deepsearch|code))",
    name: "Jina",
  },
  { maker: "nomic", id: "nomic(?=-embed)", name: "Nomic" },
  { maker: "perceptron", id: "perceptron(?=-mk\\d)", name: "Perceptron" },
  { maker: "perceptron", id: "isaac(?=-\\d)", name: "Isaac" },
  { maker: "prismMl", id: "(?:ternary-)?bonsai(?=-\\d)", name: "Bonsai" },
  { maker: "fastino", id: "gliner", name: "GLiNER" },
  { maker: "fastino", id: "gliguard", name: "GLiGuard" },
  { maker: "abacus", id: "smaug", name: "Smaug" },
  { maker: "agnes", id: "agnes(?=-?\\d)", name: "Agnes" },
  { maker: "recursive", id: "flint(?=-v?\\d)", name: "Flint" },
  { maker: "ricursive", id: "ripple(?=-\\d)", name: "Ripple" },
  { maker: "ornith", id: "ornith", name: "Ornith" },
  { maker: "openHands", id: "openhands-lm", name: "OpenHands LM" },
  { maker: "writer", id: "palmyra", name: "Palmyra" },
  { maker: "multiverse", id: "hypernova", name: "HyperNova" },
  { maker: "gryphe", id: "mythomax", name: "MythoMax" },
  { maker: "theDrummer", id: "cydonia", name: "Cydonia" },
  { maker: "theDrummer", id: "skyfall", name: "Skyfall" },
  { maker: "theDrummer", id: "unslopnemo", name: "UnslopNemo" },
  { maker: "theDrummer", id: "rocinante", name: "Rocinante" },

  { maker: "lg", id: "exaone", name: "EXAONE" },
  { maker: "lg", id: "k-exaone", name: "K-EXAONE" },
  { maker: "upstage", id: "solar(?=-(?:\\d|mini|pro|open)|:|$)", name: "Solar" },
  { maker: "naver", id: "hyperclova-?x", name: "HyperCLOVA X" },
  { maker: "kakao", id: "kanana", name: "Kanana" },
  { maker: "skTelecom", id: "a[.-]x(?=-k?\\d)", name: "A.X" },
  { maker: "trillion", id: "tri(?=-\\d+b)", name: "Tri" },
  { maker: "preferredNetworks", id: "plamo", name: "PLaMo" },
  { maker: "rakuten", id: "rakutenai", name: "RakutenAI" },
  { maker: "shisa", id: "shisa(?=-v)", name: "Shisa" },
  { maker: "motif", id: "motif(?=-\\d)", name: "Motif" },
  { maker: "alephAlpha", id: "kolibri(?=-\\d)", name: "Kolibri" },
  { maker: "alephAlpha", id: "bienenelfe", name: "Bienenelfe" },
  { maker: "lightOn", id: "lightonocr", name: "LightOnOCR" },
  { maker: "hCompany", id: "holo(?=-?\\d)", name: "Holo", joinsVersion: true },
  { maker: "speakLeash", id: "bielik", name: "Bielik" },
  { maker: "utterProject", id: "eurollm", name: "EuroLLM" },
  { maker: "bsc", id: "alia(?=-\\d)", name: "ALIA" },
  { maker: "yandex", id: "yandexgpt", name: "YandexGPT" },
  { maker: "sber", id: "gigachat", name: "GigaChat" },
  { maker: "swissAi", id: "apertus", name: "Apertus" },
  { maker: "tii", id: "falcon(?=-?(?:\\d|h\\d|e-|mamba)|:|$)", name: "Falcon" },
  { maker: "humain", id: "allam", name: "ALLaM" },
  { maker: "humain", id: "humain(?=-m\\d)", name: "HUMAIN" },
  { maker: "ai21", id: "jamba", name: "Jamba" },
  { maker: "sarvam", id: "sarvam", name: "Sarvam" },
  { maker: "ifm", id: "k2(?=-(?:horizon|think|v\\d))", name: "K2" },
  { maker: "zyphra", id: "zaya", name: "ZAYA" },
  { maker: "zyphra", id: "zonos", name: "ZONOS" },
  { maker: "zyphra", id: "zamba", name: "Zamba", joinsVersion: true },
  { maker: "riverAi", id: "river(?=-\\d)", name: "River" },
  { maker: "fermion", id: "neutrino", name: "Neutrino" },
  { maker: "loyalAi", id: "underdog(?=-)", name: "Underdog" },
  { maker: "loyalAi", id: "loyal(?=-(?:\\d|puli))", name: "Loyal" },
  { maker: "xingChen", id: "xing(?=-?\\d)", name: "Xing", joinsVersion: true },
  { maker: "sparkLlm", id: "spark(?=-x\\d)", name: "Spark" },
  { maker: "cloudflare", id: "clef", name: "Clef" },
  { maker: "cloudflare", id: "clairic", name: "Clairic" },
  { maker: "dotsStudio", id: "dots(?=\\d|\\.(?:llm|ocr|mocr|vlm))", name: "dots" },
  { maker: "jetBrains", id: "mellum", name: "Mellum", joinsVersion: true },
  { maker: "moondream", id: "moondream", name: "Moondream", joinsVersion: true },
  { maker: "internScience", id: "agents(?=-a\\d)", name: "Agents" },
  { maker: "maincode", id: "matilda(?=-)", name: "Matilda" },
  { maker: "weibo", id: "vibethinker", name: "VibeThinker" },
  { maker: "edge0", id: "edge0", name: "Edge0" },
  { maker: "lumine", id: "lumine(?=\\d)", name: "Lumine", joinsVersion: true },
  { maker: "kt", id: "midm", name: "Midm" },
  { maker: "llmJp", id: "llm-jp", name: "LLM-jp" },
  { maker: "bilgem", id: "bilge(?=-)", name: "Bilge" },
  { maker: "ai9Stars", id: "g9v(?=\\d)", name: "G9v", joinsVersion: true },
  { maker: "datalab", id: "chandra(?=-ocr)", name: "Chandra" },
  { maker: "datalab", id: "surya(?=-ocr)", name: "Surya" },
  { maker: "nanonets", id: "nanonets-ocr", name: "Nanonets OCR" },
  { maker: "athMaas", id: "ovisocr", name: "OvisOCR", joinsVersion: true },
  { maker: "athMaas", id: "ovis", name: "Ovis", joinsVersion: true },
  { maker: "athMaas", id: "marco(?=-o\\d)", name: "Marco" },
  { maker: "h2oAi", id: "h2o-danube", name: "H2O Danube", joinsVersion: true },
  { maker: "h2oAi", id: "h2o(?=-lightning)", name: "H2O" },
  { maker: "tinyLlama", id: "tinyllama", name: "TinyLlama" },
  { maker: "agentica", id: "deepcoder", name: "DeepCoder" },
  { maker: "agentica", id: "deepscaler", name: "DeepScaleR" },
  { maker: "agentica", id: "deepswe", name: "DeepSWE" },
  { maker: "nexusflow", id: "athene", name: "Athene" },
  { maker: "nexusflow", id: "starling-lm", name: "Starling LM" },
  { maker: "nexusflow", id: "nexusraven", name: "NexusRaven" },
  { maker: "defog", id: "sqlcoder", name: "SQLCoder" },
  { maker: "phind", id: "phind(?=-codellama)", name: "Phind" },
  { maker: "aionLabs", id: "aion(?=-(?:\\d|rp))", name: "Aion" },
  { maker: "sakana", id: "fugu(?=-(?:ultra|max|\\d))", name: "Fugu" },
  { maker: "sakana", id: "namazu", name: "Namazu" },
  { maker: "subquadratic", id: "subq", name: "SubQ" },
  { maker: "particle", id: "particle(?=-\\d)", name: "Particle" },
  { maker: "fireworks", id: "ember(?=-\\d)", name: "Ember" },
  { maker: "fireworks", id: "firefunction", name: "FireFunction" },
  { maker: "elorian", id: "glimpse(?=-\\d|$)", name: "Glimpse" },
  { maker: "relace", id: "relace(?=-(?:search|apply))", name: "Relace" },
  { maker: "morph", id: "morph(?=-v\\d)", name: "Morph" },
  { maker: "occ", id: "occ(?=-\\d+b)", name: "OCC" },
  { maker: "finalBench", id: "darwin(?=-\\d+b)", name: "Darwin" },
  { maker: "adept", id: "fuyu", name: "Fuyu" },
  { maker: "cactus", id: "needle(?=\\d)", name: "Needle", joinsVersion: true },
  { maker: "replit", id: "replit-code", name: "Replit Code" },
  { maker: "tesslate", id: "uigen", name: "UIGEN" },
  { maker: "tesslate", id: "omnicoder", name: "OmniCoder" },
  { maker: "seaAiLab", id: "sailor(?=\\d)", name: "Sailor", joinsVersion: true },
  { maker: "mixedbread", id: "mxbai", name: "mxbai" },
  { maker: "inclusionAi", id: "ming(?=-(?:flash|lite|omni|\\d))", name: "Ming" },
  { maker: "inclusionAi", id: "agent-venus", name: "Agent-Venus" },
  { maker: "liquid", id: "d1(?=-(?:\\d|omni))", name: "d1" },
  { maker: "bytedance", id: "doubao-seed", name: "Doubao Seed" },
  { maker: "bytedance", id: "doubao", name: "Doubao" },
  { maker: "bytedance", id: "bagel(?=-\\d)", name: "BAGEL" },
  { maker: "openai", id: "gpt-?2(?=-(?:small|medium|large|xl|mini)|$)", name: "GPT-2" },
  { maker: "meta", id: "opt(?=-\\d)", name: "OPT" },
  { maker: "meta", id: "mobilellm", name: "MobileLLM" },
  { maker: "microsoft", id: "florence(?=-\\d)", name: "Florence" },
  { maker: "baidu", id: "unlimited(?=-(?:ocr|svg))", name: "Unlimited" },
  { maker: "baidu", id: "qianfan(?=-)", name: "Qianfan" },
  { maker: "ai2", id: "tulu", name: "Tülu" },
  { maker: "nvidia", id: "hymba", name: "Hymba" },
  { maker: "nvidia", id: "nvlm", name: "NVLM" },
  { maker: "google", id: "vaultgemma", name: "VaultGemma" },
  { maker: "google", id: "cellgemma", name: "CellGemma" },
  { maker: "stepfun", id: "step-?audio", name: "StepAudio" },
  { maker: "tencent", id: "hunyuanocr", name: "HunyuanOCR" },
  { maker: "peculiarRagdoll", id: "(?:cyber-)?tiel(?=-coder)", name: "Tiel" },
  { maker: "joshuaSwarren", id: "selfforge", name: "SelfForge" },
  { maker: "migtissera", id: "tess(?=-\\d)", name: "Tess" },
  { maker: "osaurus", id: "diplodocus", name: "Diplodocus" },
  { maker: "osaurus", id: "raptor(?=-\\d)", name: "Raptor" },
  { maker: "jackrong", id: "qwopus", name: "Qwopus", joinsVersion: true },
  { maker: "empero", id: "qwythos", name: "Qwythos" },
  { maker: "internScience", id: "sage(?=-a\\d)", name: "Sage" },
  { maker: "readyArt", id: "vesper(?=-\\d)", name: "Vesper" },
  { maker: "readyArt", id: "dark-craving", name: "Dark Craving" },
  { maker: "j4n4", id: "(?:j4n4[-_])?vex(?=-\\d)", name: "Vex" },
  { maker: "raxcore", id: "rax(?=-\\d)", name: "Rax" },
  { maker: "apodex", id: "apodex", name: "Apodex" },
  { maker: "stepfun", id: "got(?=-ocr)", name: "GOT" },
  { maker: "dendrite", id: "ingot(?=-i)", name: "Ingot" },
  { maker: "rinna", id: "japanese-gpt-neox", name: "Japanese GPT-NeoX" },
  { maker: "tinyStories", id: "tinystories", name: "TinyStories" },
  { maker: "microsoft", id: "omniparser", name: "OmniParser" },
  { maker: "microsoft", id: "dialogpt", name: "DialoGPT" },
  { maker: "thomsonReuters", id: "thomson(?=-\\d)", name: "Thomson" },
  { maker: "cactus", id: "mirage(?=$)", name: "Mirage" },
  { maker: "repressedMouse", id: "repressedmouse", name: "RepressedMouse" },
  { maker: "superwhisper", id: "s1(?=-mini)", name: "S1" },
  { maker: "google", id: "supergemma", name: "SuperGemma", joinsVersion: true },
  { maker: "infiX", id: "infix", name: "InfiX" },
  { maker: "bytedance", id: "lance(?=$)", name: "Lance" },
  { maker: "webAi", id: "twil", name: "TwIL" },
  { maker: "jina", id: "reader-?lm", name: "ReaderLM" },
  { maker: "nexa", id: "octopus(?=-v\\d)", name: "Octopus" },
  { maker: "hemmingway", id: "hemmingway", name: "Hemmingway" },
  { maker: "stability", id: "stable-?beluga", name: "Stable Beluga" },
  { maker: "caveman", id: "caveling", name: "Caveling" },
  { maker: "llamaIndex", id: "ocria", name: "OCRia" },
  { maker: "pygmalion", id: "pygmalion", name: "Pygmalion" },
  { maker: "idea", id: "rex-omni", name: "Rex-Omni" },
  { maker: "namaa", id: "qari(?=-ocr)", name: "Qari" },
  { maker: "orcaRouter", id: "orcasaq", name: "OrcaSAQ" },
  { maker: "orcaRouter", id: "orcacyber", name: "OrcaCyber" },
  { maker: "together", id: "gpt-neoxt", name: "GPT-NeoXT" },
  { maker: "together", id: "gpt-jt", name: "GPT-JT" },
  { maker: "yuyao", id: "matterseek", name: "MatterSeek" },
  { maker: "nvidia", id: "locateanything", name: "LocateAnything" },
  { maker: "meta", id: "gpt4-x-alpaca", name: "GPT4 x Alpaca" },
  { maker: "huggingFace", id: "distilgpt2", name: "DistilGPT-2" },
  { maker: "theDrummer", id: "artemis(?=-\\d)", name: "Artemis" },
  { maker: "recursive", id: "flint(?=$|-(?:gguf|latest))", name: "Flint" },
  { maker: "rhymes", id: "aria(?=$|-(?:chat|base|ui))", name: "Aria" },
  { maker: "sandflow", id: "dust-research", name: "Dust Research" },
  { maker: "generalReasoning", id: "relic-y2k", name: "Relic Y2K" },
  { maker: "generalReasoning", id: "avalon-m1", name: "Avalon M1" },
  { maker: "reducto", id: "rolmocr", name: "RolmOCR" },
  { maker: "starVector", id: "starvector", name: "StarVector" },
  { maker: "gsaiMl", id: "llada", name: "LLaDA", joinsVersion: true },
  { maker: "autoTrust", id: "autotrust", name: "AutoTrust" },
  { maker: "sapient", id: "hrm-text", name: "HRM Text" },
  { maker: "intel", id: "neural-chat", name: "Neural Chat" },
  { maker: "novaSky", id: "sky-t1", name: "Sky-T1" },
  { maker: "bioMistral", id: "biomistral", name: "BioMistral" },
  { maker: "blackfrost", id: "cyber-frost", name: "Cyber Frost" },
  { maker: "supraLabs", id: "supra(?=\\d)", name: "Supra", joinsVersion: true },
  { maker: "cjvt", id: "gams", name: "GaMS", joinsVersion: true },
  { maker: "qmd", id: "qmd-query-expansion", name: "QMD Query Expansion" },
  { maker: "nl2sh", id: "nl2sh", name: "NL2SH" },
  { maker: "whiteRabbitNeo", id: "whiterabbitneo", name: "WhiteRabbitNeo" },
  { maker: "whiteRabbitNeo", id: "deephat", name: "DeepHat" },
  { maker: "multimodalArt", id: "yue(?=-s\\d)", name: "YuE" },
  { maker: "omniGen", id: "omnigen", name: "OmniGen", joinsVersion: true },
  { maker: "stanford", id: "biomedlm", name: "BioMedLM" },
  { maker: "monkeyOcr", id: "monkeyocr", name: "MonkeyOCR" },
  { maker: "alicanKiraz", id: "cybersecurity-baronllm", name: "BaronLLM" },
  { maker: "openLm", id: "open_?llama", name: "OpenLLaMA" },
  { maker: "ponzles", id: "agentic-harness", name: "Agentic Harness" },
  { maker: "scarletKc", id: "scarletkc", name: "ScarletKc" },
  { maker: "sauers", id: "daughter-eim", name: "Daughter EIM", joinsVersion: true },
  { maker: "sabiCap", id: "sabi-noema", name: "Sabi Noema" },
  { maker: "chroma", id: "context(?=-1$)", name: "Context" },
  { maker: "deepGrove", id: "maple(?=-preview)", name: "Maple" },
  { maker: "syzygy", id: "majorana(?=-\\d)", name: "Majorana" },
  { maker: "tiiny", id: "smallthinker", name: "SmallThinker" },
  { maker: "observerx", id: "rvn-glimmer", name: "RVN Glimmer" },
  { maker: "huihui", id: "huihui-cyberstrike", name: "Huihui CyberStrike" },
  { maker: "qvac", id: "visionpsy", name: "VisionPsy", joinsVersion: true },
  { maker: "skunkworks", id: "bakllava", name: "BakLLaVA" },
  { maker: "tomLab", id: "huginn", name: "Huginn" },
  { maker: "cisco", id: "foundation-sec", name: "Foundation-Sec" },
  { maker: "cisco", id: "antares(?=-\\d)", name: "Antares" },
  { maker: "thirdIntelligence", id: "edama", name: "Edama" },
  { maker: "numina", id: "numinamath", name: "NuminaMath" },
  { maker: "sambaNova", id: "bloomchat", name: "BLOOMChat" },
  { maker: "chatDoc", id: "ocrflux", name: "OCRFlux" },
  { maker: "flashLabs", id: "chroma(?=-\\d)", name: "Chroma" },
  { maker: "llmsForAll", id: "millie(?=-\\d)", name: "Millie" },
  { maker: "soofi", id: "soofi", name: "Soofi" },
  { maker: "uer", id: "gpt2-chinese", name: "GPT-2 Chinese" },
  { maker: "omAiLab", id: "vlx-seek", name: "VLX Seek" },
  { maker: "inferenceNet", id: "schematron", name: "Schematron" },
  { maker: "mlabonne", id: "neuraldaredevil", name: "NeuralDaredevil" },
  { maker: "epfl", id: "meditron", name: "Meditron" },
  { maker: "iQuest", id: "iquest-coder", name: "IQuest Coder" },
  { maker: "qihoo360", id: "tinyr1", name: "TinyR1" },
  { maker: "rio", id: "rio(?=-\\d)", name: "Rio" },
  { maker: "sciPhi", id: "triplex", name: "Triplex" },
  { maker: "xlnet", id: "xlnet", name: "XLNet" },
  { maker: "slm4all", id: "slm4all", name: "SLM4ALL" },
  { maker: "sophosympatheia", id: "midnight-miqu", name: "Midnight Miqu" },
  { maker: "katanemo", id: "arch-router", name: "Arch Router" },
  { maker: "gptOmni", id: "mini-omni", name: "Mini-Omni", joinsVersion: true },
  { maker: "maxwell", id: "maxwell(?=-v\\d)", name: "Maxwell" },
  { maker: "marinara", id: "nemomix", name: "NemoMix" },
  { maker: "gnani", id: "gnani", name: "Gnani" },
  { maker: "gnani", id: "evon(?=-v\\d)", name: "Evon" },
  { maker: "simpleScaling", id: "s1(?=(?:\\.1)?-\\d+b)", name: "S1" },
  { maker: "triadParty", id: "deepsex", name: "DeepSex" },
  { maker: "fractal", id: "fathom-r1", name: "Fathom-R1" },
  { maker: "diffuspace", id: "clover(?=-\\d+b)", name: "Clover" },
  { maker: "cadence", id: "cadence(?=-\\d+b)", name: "Cadence" },
  { maker: "quantCartel", id: "sorcererlm", name: "SorcererLM" },
  { maker: "huggingFace", id: "smolswarm", name: "SmolSwarm" },
  { maker: "huggingFace", id: "carbon(?=-x$)", name: "Carbon" },
  { maker: "baai", id: "arex", name: "AREX" },
  { maker: "theDrummer", id: "amuse-glummer", name: "Amuse Glummer" },
  { maker: "theDrummer", id: "orion(?=-\\d+b-a)", name: "Orion" },
  { maker: "openai", id: "openai-gpt(?=$)", name: "GPT" },
  { maker: "amazon", id: "mistrallite", name: "MistralLite" },
  { maker: "tencent", id: "wevisone", name: "WeVisOne" },
  { maker: "tencent", id: "wedlm", name: "WeDLM" },
  { maker: "tencent", id: "hy(?=-memory)", name: "Hy" },
  { maker: "ibm", id: "powermoe", name: "PowerMoE" },
  { maker: "nomic", id: "gpt4all", name: "GPT4All" },
  { maker: "sber", id: "rugpt", name: "ruGPT" },
  { maker: "sber", id: "mgpt(?=$|-)", name: "mGPT" },
  { maker: "thinkingMachines", id: "tml(?=-d\\d)", name: "TML" },
  { maker: "j4n4", id: "(?:j4n4[-_])?flux(?=-35b)", name: "Flux" },
];

// A family ends at a digit or a separator, so `qwenish` and `mistralproxy` are nobody's.
const FAMILY_MATCHERS = MODEL_FAMILIES.map((family) => ({
  family,
  pattern: new RegExp(
    // `open-` and `labs-` are Mistral's own; elsewhere they are part of another model's name.
    `^(?:(?:${MAKER_IDS[family.maker]})[-._]+)*${family.maker === "mistral" ? "(?:(open|labs)-)?" : "()"}(?:${family.id})(?=[\\d.:_-]|$)`,
    "i",
  ),
  // Another maker in front is where the model runs, as in `tencent/glm-5.1`, so that stays.
  makerPrefix: new RegExp(`(?:^|(/))(?:${MAKER_IDS[family.maker]})/$`, "i"),
}));

// Most ids that reach the search name no family at all; one pass rules them out.
const ANY_FAMILY = new RegExp(
  `(?:^|[-._])(?:${MODEL_FAMILIES.map(({ id }) => id).join("|")})(?=[\\d.:_-]|$)`,
  "i",
);

// Bedrock writes `us.deepseek.r1-v1:0`: a region, the maker, and a revision of its own.
const BEDROCK_REGION = /^(?:us-gov|us|eu|apac|jp|in|au|ca|global)\./i;
const BEDROCK_ID = /^[a-z][a-z\d-]*\.[a-z]/i;
const BEDROCK_REVISION = /-v?\d+:\d+$/i;

interface FamilyModel {
  readonly family: ModelFamily;
  readonly makerPrefix: RegExp;
  readonly lead: string;
  readonly rest: string;
  /** What a fine-tune puts in front: `Huihui` in `Huihui-Qwen3.8-27B-abliterated`. */
  readonly tune: string;
}

function parseOwnFamily(id: string): Omit<FamilyModel, "tune"> | null {
  for (const { family, pattern, makerPrefix } of FAMILY_MATCHERS) {
    const match = pattern.exec(id);
    if (match) {
      return { family, makerPrefix, lead: match[1] ?? "", rest: id.slice(match[0].length) };
    }
  }
  return null;
}

// Closed brands have their own naming, also behind a maker or a region: `us.anthropic.claude-...`.
const CLOSED_BRAND =
  /^(?:[a-z-]+\.)*(?:(?:anthropic|openai|google|x-?ai|meta|cursor|azure|aws|databricks|vertex)-)?(claude|gpt(?!2|-(?:oss|neo|2(?![\d.])|jt?(?![a-z])))|chatgpt|codex|gemini|grok|composer|muse(?!-(?:glimmer|spark-open))|o\d)(?=[-.:\d]|$)/i;

export type ClosedBrand = "claude" | "gpt" | "gemini" | "grok" | "composer" | "muse";

// No real id is longer. The searches below cost more than its length, so longer ones are left alone.
const LONGEST_ID = 200;

// 128k, 256k, 1m.
const BRACKET_SIZE = /\[(\d+[km])\]$/i;
const CONTEXT_SIZE = /[-:](?:\d+k|(?:[1-9]|10)m)(?=[-:]|$)/gi;

/** MiniMax M1's 40k and 80k are thinking budgets, TinyStories' 1M its weights: different models. */
const sizeNamesModel = ({ family, rest }: FamilyModel) =>
  family.name === "TinyStories" || (family.name === "MiniMax" && /^-m1(?![\d.])/i.test(rest));

// ACP agents write `["provider","model"]`, Claude Code `model[1m]`.
const withoutBracketSize = (id: string) => id.replace(/\[\w+\](?="?\]?$)/, "");
const segments = (id: string) =>
  id.length > LONGEST_ID
    ? []
    : withoutBracketSize(id)
        .split(/[/",[\]\s]+/)
        .filter(Boolean);

/** The closed brand whose model an id names, whatever serves it. */
export function closedBrand(id: string): ClosedBrand | null {
  const brand = CLOSED_BRAND.exec(segments(id).at(-1) ?? "")?.[1]?.toLowerCase();
  if (brand === undefined) return null;
  // OpenAI also sells `o3`, `chatgpt-...` and `codex-...`.
  return /^(?:o\d|chatgpt|codex)$/.test(brand) ? "gpt" : (brand as ClosedBrand);
}

function parseUncached(model: string): FamilyModel | null {
  // OpenRouter marks an id that follows a family's newest release with `~`.
  const local = model.replace(/^~/, "").replace(BEDROCK_REGION, "");
  const id = BEDROCK_ID.test(local) ? local.replace(BEDROCK_REVISION, "") : local;
  if (!ANY_FAMILY.test(id)) return null;
  const own = parseOwnFamily(id);
  if (own) return { ...own, tune: "" };
  if (CLOSED_BRAND.test(id)) return null;
  for (const separator of id.matchAll(/[-_]/g)) {
    const inner = parseOwnFamily(id.slice(separator.index + 1));
    // With its version the family is the base model; without, it may be any word.
    if (
      inner &&
      !inner.family.alone &&
      /^(?:-[a-z]+)?[-:]?[a-z]?\d/i.test(inner.rest.replace(CONTEXT_SIZE, ""))
    ) {
      return { ...inner, tune: id.slice(0, separator.index) };
    }
  }
  return null;
}

// Lists and rows ask for the same few ids on every render.
const PARSED_LIMIT = 2048;
const parsed = new Map<string, FamilyModel | null>();

function parseFamilyModel(model: string): FamilyModel | null {
  if (model.length > LONGEST_ID) return null;
  let result = parsed.get(model);
  if (result === undefined) {
    result = parseUncached(model);
    if (parsed.size >= PARSED_LIMIT) parsed.delete(parsed.keys().next().value!);
    parsed.set(model, result);
  }
  return result;
}

// These also serve other makers' models, so a path through them names the host.
const HOSTS = new Set<ModelMaker>([
  "amazon",
  "baidu",
  "cloudflare",
  "databricks",
  "fireworks",
  "huawei",
  "orcaRouter",
  "qwen",
  "snowflake",
  "tencent",
  "together",
  "venice",
]);
const MAKER_BY_ID = new Map(
  Object.entries(MAKER_IDS).flatMap(([maker, ids]) =>
    HOSTS.has(maker as ModelMaker)
      ? []
      : ids
          .split("|")
          // `z-?ai` is written both ways.
          .flatMap((id) => [id.replace("-?", "-"), id.replace("-?", "")])
          .map((id): [string, ModelMaker] => [id, maker as ModelMaker]),
  ),
);

/** The maker a repository path names: `nvidia` in `nvidia/LocateAnything-3B`. */
function makerOfPath(path: string, model: string): ModelMaker | null {
  if (path === "" || CLOSED_BRAND.test(model) || /^(?:auto|default|free|custom)\b/i.test(model)) {
    return null;
  }
  return MAKER_BY_ID.get(path.replace(/^~/, "").toLowerCase()) ?? null;
}

/** The maker of the model an id names, however many provider names come before it. */
export function modelMaker(id: string | null | undefined): ModelMaker | null {
  const [path = "", last = ""] = ["", ...segments(id ?? "")].slice(-2);
  if (!last) return null;
  // In `["provider","model"]` the first is where it runs.
  return (
    parseFamilyModel(last)?.family.maker ??
    (id!.includes(`${path}/`) ? makerOfPath(path, last) : null)
  );
}

/**
 * The id without the context size a host serves the model at: `mistral-5-nano-256k` is
 * `mistral-5-nano`. Other makers' ids are kept, where a size can be a model and a price of its own.
 */
export function withoutContextSize(id: string): string {
  // An ACP pair ends in `"]`.
  const end = id.endsWith('"]') ? id.length - 2 : id.length;
  const start =
    Math.max(id.lastIndexOf("/"), end < id.length ? id.lastIndexOf('"', end - 1) : -1) + 1;
  const model = id.slice(start, end).replace(BRACKET_SIZE, "");
  const found = parseFamilyModel(model);
  if (!found) return id;
  // Where the first size names the model, only one after it is the context's.
  let kept = sizeNamesModel(found) ? 1 : 0;
  const short = model.replace(CONTEXT_SIZE, (size) => (kept-- > 0 ? size : ""));
  // `step-128k` has no version, so its size is all that makes it a model's id.
  return id.slice(0, start) + (parseFamilyModel(short) ? short : model) + id.slice(end);
}

const ACRONYM =
  /^(?:vl|ocr|it|oss|moe|rl|mtp|tee|xs|us|eu|tts|tng|r1t\d?|mt\d*|gguf|awq|gptq|qat|mlx|bf16|(?:nv)?fp\d+|int\d+)$/i;
// Sizes: 480b, 0.5b, a35b, 8x22b, e4b, 1t, 128k, 1m. GLM's vision models: 4.5v.
const SIZE = /^(?:(?:[aer]|\d+x)?\d+(?:\.\d+)?[bkmte]|\d+(?:\.\d+)?v)$/i;
// A date is one word: without it `qwen-plus-2025-07-28` would read like `qwen-plus`.
const DATE = /(?<=-)(?:\d{4}-\d{2}-\d{2}|\d{2}-(?:\d{4}|\d{2}))(?![\da-z])/i;
// Ids that cannot hold a point write 3.1 as `3-1`, `3_1` or, on Fireworks, `3p1`. `q4_0` is a quant.
const SPLIT_VERSION = /(?<![\d.q])(\d)[-_p](\d)(?=v?(?:[-:]|$))/gi;

// `_` also joins a quant: `q4_K_M`.
const WORD_BREAK = /[-:]+|_(?=[A-Za-z]{2})/;

function modelWord(word: string): string {
  if (ACRONYM.test(word)) return word.toUpperCase();
  if (SIZE.test(word)) return word.toUpperCase().replace("X", "x");
  if (/^flashx$/i.test(word)) return "FlashX";
  return word.charAt(0).toUpperCase() + word.slice(1);
}

function modelWords(text: string): ReadonlyArray<string> {
  const date = DATE.exec(text)?.[0];
  return (date ? text.replace(date, "@") : text)
    .replace(SPLIT_VERSION, "$1.$2")
    .split(WORD_BREAK)
    .filter(Boolean)
    .map((word) => (word === "@" && date ? date : modelWord(word)));
}

/**
 * Labels an id no family here claims, so a model released after this build still reads well:
 * `newmodel-3-27b-it` is "Newmodel 3 27B IT". Null for closed brands and for ids without a version,
 * which may be a router, an alias or a setting.
 */
export function formatUnknownModel(prefix: string, model: string): string | null {
  const id = model.replace(/^~/, "");
  const path = /([^/]+)\/$/.exec(prefix)?.[1] ?? "";
  // The maker's logo says it already.
  const provider = makerOfPath(path, id) ? prefix.slice(0, -path.length - 1) : prefix;
  return id.length <= LONGEST_ID &&
    /^[a-z][\w.:-]*$/i.test(id) &&
    /[-:]/.test(id) &&
    /\d/.test(id) &&
    !/[\da-f]{8}-[\da-f]{4}-/i.test(id) &&
    !CLOSED_BRAND.test(id)
    ? provider + modelWords(id).join(" ")
    : null;
}

/** Labels an id of a known family, or null. `prefix` is the path before it, which may be kept. */
export function formatFamilyModel(
  prefix: string,
  model: string,
  keepContextSize = false,
): string | null {
  const found = parseFamilyModel(
    keepContextSize ? model.replace(BRACKET_SIZE, "-$1") : withoutContextSize(model),
  );
  if (!found) return null;
  const { family, makerPrefix, lead, tune } = found;
  const date = DATE.exec(found.rest)?.[0];
  const rest = (date ? found.rest.replace(date, "@") : found.rest).replace(SPLIT_VERSION, "$1.$2");
  const version = family.joinsVersion
    ? /^(?:\d+(?:\.\d+)*|-\d{1,2}(?:\.\d+)*(?=[-:]|$))/.exec(rest)?.[0]
    : undefined;
  const words = rest
    .slice(version?.length ?? 0)
    .replace(/^[._]/, "")
    .split(WORD_BREAK)
    .filter(Boolean)
    .map((word) => (word === "@" && date ? date : modelWord(word)));
  const provider = prefix
    .replace(/^~/, "")
    .replace(makerPrefix, "$1")
    .replace(/^accounts\/([^/]+)\/(?:models|routers)\/$/, "$1/");
  const name = `${tune ? `${modelWords(tune).join(" ")} ` : ""}${lead ? `${modelWord(lead)} ` : ""}${family.name}${version?.replace("-", "") ?? ""}`;
  return [`${provider}${name}`, ...words].join(" ");
}
