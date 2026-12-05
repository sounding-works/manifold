---
name: manifold-docs
description: >-
  Write and review mfd public engine docs. Use when editing mfd/docs/docs,
  composing manifold.soundingworks.uk, publishing mfd-web after a mfd release, or when
  /manifold-release calls this skill. Surgical edits only: complete and accurate,
  no sweeping rewrites.
---

# mfd public documentation

SoT for engine how-tos is [docs/docs](../../../docs/docs) in this repo. `/manifold-release` calls this skill. Do not restate Cloud `public-docs`. New sentences follow sibling skill **`mfd-voice`** (mfd-web). Do not restyle a page to match mill copy.

## Where to edit

| Surface | Path | Action |
|---------|------|--------|
| Engine how-tos | `mfd/docs/docs/` (`getting-started`, `cli`, `connectors`, `cdc`, `configuration`, `concepts`, `operations`, `python.md`, `index.md`) | Edit here |
| manifold.soundingworks.uk copies | `mfd-web/docs/getting-started`, `cli`, `connectors`, `cdc`, `configuration`, `concepts`, `operations`, `python.md`, `mfd.md` | MUST NOT hand-edit — `npm run docs:compose` copies them |
| mfd-web-owned | `mfd-web/docs/index.md`, `about.md`, `contact.md`, blog, GTM | Change a drifted version/install pin only |

Compose: sibling [mfd-web/scripts/compose-mfd-docs.mjs](../../../../mfd-web/scripts/compose-mfd-docs.mjs). Publish: [cloud/scripts/publish-mfd-web.sh](../../../../cloud/scripts/publish-mfd-web.sh) after the engine tag is on PyPI/GitHub/CDN.

## Surgical rule

Change the drifted fact (version, URL, flag, connector name, one clause). Do not rewrite surrounding sentences, restyle pages, or expand scope. If a page is already accurate for this release, leave it.

After a published tag whose `docs/docs` changed: compose in mfd-web; publish if Objects creds are available. Commit mfd-web only for owned-page edits, not generated copies.
