# Stack Research

## Recommended stack

Keep the existing `deno.json` toolchain: Deno-native TypeScript, direct JSR publication, isolatedDeclarations, manual nodeModulesDir. Existing Applesauce core/common/relay/signers/loaders are pinned to npm prerelease 0.0.0-next-20261007145845, RxJS ^7.8.2, noble curves/hashes ^2.2.0, and scure base ^2.2.0. These are observed configured versions, not a recommendation to upgrade to newest versions. No dependency upgrade is needed for M1.

Reuse existing Schnorr, NIP-44, HKDF, event hashing, RumorStore, model, and subscription abstractions. Add protocol codecs and explicit public types rather than introducing another framework. Preserve external bare imports and relative .ts suffixes.

## Verification

Use @std/testing and @std/expect, existing restricted Deno test task, and op/resource sanitizers. Independent wire fixtures must use constants derived from pinned CORD bytes rather than a serializer/decoder round trip alone. Public type changes need all seven export tests, deno doc --lint, deno publish --dry-run, examples check, and docs build as applicable.

## Confidence and sources

High: repository deno.json and AGENTS.md directly define toolchain and gates. High: [CORD-02 Appendix A/B](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md) establishes crypto and encoding. No npm/tsc build, sibling source links, slow-types bypass, or new dependency search is justified by this milestone.
