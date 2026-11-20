import type { ISigner } from "applesauce-signers";

/** Observe a signer proof for at most this budget; never claim the signer operation was recalled. */
export function observeRotationSigner(signer: ISigner, signal: AbortSignal, timeoutMs = 8_000): ISigner {
  const nip44 = signer.nip44;
  if (!nip44) return signer;
  const expires = Date.now() + timeoutMs;
  return {
    getPublicKey: () => signer.getPublicKey(),
    signEvent: (event) => signer.signEvent(event),
    nip44: {
      encrypt: (pubkey, text) => nip44.encrypt(pubkey, text),
      decrypt: async (pubkey, text) => {
        signal.throwIfAborted();
        const remaining = expires - Date.now();
        if (remaining <= 0) throw new Error("Root rekey signer timed out");
        const clearDeadline = clearTimeout.bind(globalThis);
        let stop!: () => void;
        let deadline: ReturnType<typeof setTimeout> | undefined;
        const ended = new Promise<never>((_resolve, reject) => {
          stop = () => reject(signal.reason);
          signal.addEventListener("abort", stop, { once: true });
          deadline = setTimeout(() => reject(new Error("Root rekey signer timed out")), remaining);
        });
        try {
          return await Promise.race([nip44.decrypt(pubkey, text), ended]);
        } finally {
          clearDeadline(deadline);
          signal.removeEventListener("abort", stop);
        }
      },
    },
  };
}
