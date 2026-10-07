# @applesauce/concord

## Unreleased

## 0.1.0

The first release of `@applesauce/concord` on JSR.

### Fork and versioning

- **Hard fork.** This package is a hard fork of the unreleased npm package `applesauce-concord`, republished on JSR
  under the `@applesauce` scope as `@applesauce/concord`. The npm name is retired; nothing further is published under it
  from this repository.
- **Version reset from `6.2.0` to `0.1.0`.** The old `6.2.0` inherited the applesauce monorepo's shared version number
  rather than describing this package's own maturity. As a standalone package with a newly narrowed public surface, it
  restarts at `0.1.0`. The `6.2.0` history below is kept for provenance; it was never published to npm, so no consumer
  upgrade path crosses the reset.

### Deno and JSR migration

- **Deno-native source.** The whole library is Deno-first TypeScript. Relative imports carry `.ts` extensions, external
  imports are bare specifiers resolved through the `deno.json` import map, and no source file contains a `jsr:` or
  `npm:` specifier.
- **No build step.** JSR publishes the TypeScript sources directly, so there is no `tsc` compile, no `dist/` directory
  and no separate declaration emit. What you read in the repository is what you import.
- **Seven barrel entrypoints.** JSR export maps carry no wildcards, so the public surface is exactly
  `@applesauce/concord` and its `/helpers`, `/operations`, `/factories`, `/casts`, `/models` and `/client` subpaths.
- **`@std/testing` test suite.** The suite moved from vitest to `@std/testing/bdd` with `@std/expect`, and runs under
  `deno test` with the operation and resource sanitizers enabled.
- **JSR slow-types compliance.** Every public signature carries an explicit type annotation, and `isolatedDeclarations`
  is enabled so a regression surfaces at `deno check` time. The package publishes without `--allow-slow-types`. These
  are annotations only — no runtime behaviour changed anywhere to satisfy them.
- **API documentation.** Every exported symbol carries a JSDoc comment and each of the seven barrels carries an
  `@module` doc, so the published API renders fully on jsr.io.

### Breaking

Relative to the unreleased `applesauce-concord` npm package:

- **Four symbols were removed from the `./client` barrel** (and, through it, from the root barrel):
  `RotationCoordinator`, `shouldAdoptRotation`, `InviteRevocationPublishError` and `requireInviteRevocationAck`.
  Rotation and invite-revocation internals are engine details; the rotation _types_ remain type-exported.
- **Three auth symbols stay internal** and are not re-exported from any barrel: `createUserAuthHandler`,
  `lookupRelayStatus` and `connectedRelays$`. The `./client` barrel exposes `StreamSigners` and its options type as the
  supported auth surface.
- **Wildcard subpath imports are gone.** The npm package exposed `./helpers/*`-style deep subpaths; JSR export maps
  cannot express them. Import from the seven barrels instead — for example `@applesauce/concord/helpers` rather than
  `applesauce-concord/helpers/invite-bundle`.

### Type surface

- **The `User` getter augmentation was replaced by exported interfaces.** Importing the package no longer augments
  applesauce's `User` type with `concordCommunityList$` and `concordInviteList$`, because JSR rejects ambient module
  augmentations in published source. Both getters are still registered on `User.prototype` at import time and behave
  exactly as before — only the typing moved. Consumers now cast to the exported `ConcordCommunityListUser` or
  `ConcordInviteListUser` interface from `@applesauce/concord/casts`:

  ```ts
  (user as ConcordCommunityListUser).concordCommunityList$;
  ```

  Alternatively, declare the augmentation in your own code, which is not published and so may still use
  `declare module`. The README shows both routes.

- **Ten types became public as types only.** Each was already reachable through a public signature; naming it makes the
  published API documentable and usable. None of them adds a runtime export, so no barrel's runtime symbol list changed.

  | Entrypoint                               | Types                                                                                                                            |
  | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
  | `@applesauce/concord/client` (and root)  | `ConcordRumorStore`, `ConcordStorage`, `ConcordStoreFactory`, `ConcordUploader`, `ConcordUploadProgress`, `ConcordUploadOptions` |
  | `@applesauce/concord/helpers` (and root) | `RuleKind`, `RuleForPresent`, `AssertNever`, `RuleTableKeysExactly`                                                              |

- **The internal `PlaneStore` alias was removed.** It was never exported, so there is no consumer-visible removal:
  `ConcordCommunityStores.guestbook` and `ConcordCommunityStores.observed` now name the `applesauce-core`
  `RumorStore | AsyncRumorStore` union directly instead of going through the alias.

## 6.2.0

Initial release as a standalone package.
