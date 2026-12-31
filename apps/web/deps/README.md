The Words tarball is a build of [pierrecomputer/pierre](https://github.com/pierrecomputer/pierre) with the additions below, taken as it is from the upstream release Noli is based on. The JSON file at its root records the source commit and the base it was built on. It adds opt-in options, all off by default so default output stays byte-identical to upstream:

- `singleTilde: false`: only `~~` strikes.
- `windowsPaths`: backslashes in Windows drive paths stay.
- `codeMeta`: code fence info after the language becomes `data-meta`.
- `sourcePositions`: `data-sourcepos` byte ranges on list items, links, images, code blocks, math and directives.
- `directives`: the named remark-directive text and leaf directives.
- `escapeHtml`: raw HTML renders as escaped text.
- `leadingWhitespace`: spaces typed at the start of paragraph lines show, in `data-leading-whitespace` spans.
- `texDelimiters`: with `math`, `\(…\)` and `\[…\]` are math, as Noli's llm-math reads them.
- `autolinkBoundaries`: end ASCII bare URLs before CJK/Arabic punctuation and keep trailing `_`/`~` when not closing emphasis.

Noli keeps no fork of its own: a new tarball arrives with an upstream sync. Never change it with a pnpm patch, because the next tarball would drop the patch without a trace.
