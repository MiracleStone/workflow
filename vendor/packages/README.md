# Agent Link release artifact

AgentsTeam consumes `@nomi/agent-link` from the content-addressed npm archive in this directory. `npm ci` needs no adjacent Nomi checkout. The archive filename is its SHA-256; the adjacent `.provenance.json` records npm integrity, each published file's SHA-256, exports, and the upstream working-tree state.

For a declared executable whose hashbang ends in CRLF, npm's `bin-links` installation step changes that first line to LF. Provenance records the exact installed hash for this standard transformation as well as the original source hash. Runtime content remains unchanged.

Editable source still belongs to the Nomi `packages/agent-link` library. This directory contains an immutable release artifact, not another maintained source tree. The current snapshot includes the complete declared runtime files, including upstream changes not yet committed; the recorded Git HEAD alone does not reproduce that snapshot. No independent source repository extraction is claimed.

To update, run `npm pack` against an authorized upstream snapshot with lifecycle scripts disabled, verify every declared runtime file is included, hash the archive and its source files, and record a new provenance document. Update the root `file:vendor/packages/<sha256>.tgz` dependency and lockfile, then run `npm run verify:independent-install`. Retain artifacts still referenced by a lockfile or acceptance evidence.

The upstream snapshot declares no package license and contains no license file. The provenance records that absence without assigning a new license. Any license files supplied by a future upstream release must remain in its npm artifact.
