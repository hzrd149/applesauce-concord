# Crypto backends

Concord's crypto provider is shared by all clients using the same module instance, like its group-key cache. Install a
provider after initializing any optional WASM library:

```ts
import { createCryptoBackend, setCryptoBackend } from "@applesauce/concord/helpers";

// adapter exposes supported CryptoBackend capabilities using a ready implementation.
setCryptoBackend(createCryptoBackend(adapter));
```

Omitted capabilities use the built-in Noble, nostr-tools and WebCrypto implementations. An operation failure is returned
to its caller, never retried with a different backend. Apps own initialization failure handling and saved backend
preferences; keep the default provider installed until an alternative is ready.

## Choose capabilities

You can replace hashing, key derivation, Schnorr operations, event signing and verification, NIP-44, pin-disclosure
primitives, and async media encryption, verification and decryption (`encryptAesGcm`, `decryptAesGcm`, `digest`, with
keys and nonces from `randomBytes`). Existing synchronous APIs stay synchronous.

Default event operations compose the provider's hash, public-key and Schnorr methods; default group derivation uses its
HKDF, public-key and extract methods. A whole-operation override takes precedence. HKDF/HMAC, NIP-44 and secure secret
generation are independent capabilities: overriding SHA-256 or randomness does not patch their dependency internals.
Media's asynchronous `digest` is separate from synchronous `sha256`.

Event-oriented WASM libraries can supply `finalizeEvent`, `getPublicKey` and `verifyEvent` without implementing
standalone Schnorr or NIP-44. Adapt their return types and invalid-event behavior to the provider contract. Verification
must check both the event id and signature and preserve the shared verification-cache contract.

## Keep caches independent

`setGroupKeyCache` still controls caching. Switching or resetting the provider retains cached keys, since every backend
must produce the same protocol values. `setGroupKeyDeriver` replaces only the active provider's derivation capability;
calling it without an argument restores derivation composed from the current provider's primitives.

`getCryptoBackend()` captures the current immutable provider. `resetCryptoBackend()` restores built-in capabilities. An
in-flight media decryption retains its captured provider through both hash checks and decryption. Subsequent crypto
calls use the newly installed provider.

## Integration boundary

The provider covers Concord-owned crypto, including local wraps, writer certificates, stream relay authentication and
attachment encryption before upload. User-supplied signers, an application-owned EventStore, your uploader and
operations inside Applesauce dependencies retain their own configuration. Configure those separately when selecting a
backend across an entire application.

The default wrapped-event verifier continues to call Applesauce's existing hook. Supplying `verifyEvent` also selects it
for Concord wrapped events unless `verifyWrappedEvent` is explicitly supplied. Backend selection is separate from
application verification policy; changing signing alone does not replace the wrapped-event verifier.
