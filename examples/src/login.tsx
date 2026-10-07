/**
 * Login gate for the shared example session. Generated and pasted keys are
 * stored unencrypted in `localStorage`; `activateAccount` reloads on identity changes.
 */
import { useState } from "react";
import { use$ } from "applesauce-react/hooks";
import { ExtensionAccount, PrivateKeyAccount } from "applesauce-accounts/accounts";
import { ExtensionMissingError } from "applesauce-signers";
import type { IAccount } from "applesauce-accounts";
import { accountTypeLabel, activateAccount, manager, npubLabel, restoreFailed } from "./session.ts";

// Copywriting Contract strings (UI-SPEC). One unbroken literal each, so `deno fmt` never wraps them.
const HEADING = "Log in to run the examples";
const HEADING_FOR_EXAMPLE = "Log in to open ";
const BODY =
  "All six examples sign and decrypt as one shared identity. Switching identity later reloads the page so no example keeps state from the old one.";
const RESTORE_WARNING = "Saved identities could not be read and were cleared. Log in again to continue.";
const SAVED_LABEL = "Saved identities";
const USE_LABEL = "Use";
const REMOVE_LABEL = "Remove";
const REMOVE_CONFIRM_LABEL = "Remove identity";
const KEEP_LABEL = "Keep identity";
const EXTENSION_LABEL = "Log in with extension";
const EXTENSION_PENDING_LABEL = "Waiting for extension…";
const STORAGE_DISCLOSURE =
  "Generated and pasted keys are saved unencrypted in this browser's localStorage. Use throwaway keys only, never a key that holds anything you care about.";
const GENERATE_LABEL = "Generate throwaway key";
const KEY_FIELD_LABEL = "Paste an nsec or hex private key";
const KEY_PLACEHOLDER = "nsec1… or 64-character hex";
const KEY_SUBMIT_LABEL = "Log in with key";
const EXTENSION_MISSING_ERROR =
  "No Nostr extension found. Install a NIP-07 extension such as Alby or nos2x and reload, or log in with a local key below.";
/** How long the extension may take to return a public key before the attempt fails (WR-04). */
const EXTENSION_TIMEOUT_MS = 30_000;
// Rendered inside `extensionFailedError`, after "The extension did not return a public key: ".
const EXTENSION_TIMEOUT_MESSAGE = "no answer after 30 seconds";
// Fixed copy: it never echoes the pasted input, so a key cannot leak into the DOM (T-04-12).
const INVALID_KEY_ERROR =
  "That is not a valid nsec or 64-character hex private key. Check for missing characters and paste it again.";

/** Extension failure copy for any error other than a missing extension. */
function extensionFailedError(message: string): string {
  return `The extension did not return a public key: ${message}. Approve the request in your extension, then try again.`;
}

/** Inline remove-confirmation copy (UI-SPEC Destructive actions). */
function removeConfirmation(shortNpub: string): string {
  return `Remove ${shortNpub}? A generated or pasted key is deleted from this browser and cannot be recovered.`;
}

/** Message text of an unknown thrown value, rendered as React text only. */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

type Method = "extension" | "generate" | "key";

/**
 * The three-method login gate. Pass `exampleId` when it stands in for an example route, so the
 * heading names the example the user was trying to open.
 */
export function Login({ exampleId }: { exampleId?: string }) {
  // Subscribing keeps the saved-identity list in sync after a removal (no reload needed).
  const accounts = use$(manager.accounts$) ?? [];
  const [pending, setPending] = useState<Method | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [keyInput, setKeyInput] = useState("");
  const [confirmingId, setConfirmingId] = useState<string | null>(null);

  const busy = pending !== null;
  const trimmedKey = keyInput.trim();

  async function loginWithExtension() {
    setPending("extension");
    setError(null);
    // Some NIP-07 extensions never settle getPublicKey when the prompt is dismissed. The wait is
    // bounded because every method stays disabled while one is pending (WR-04).
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const account = await Promise.race([
        ExtensionAccount.fromExtension(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error(EXTENSION_TIMEOUT_MESSAGE)), EXTENSION_TIMEOUT_MS);
        }),
      ]);
      activateAccount(account);
    } catch (err) {
      setPending(null);
      setError(err instanceof ExtensionMissingError ? EXTENSION_MISSING_ERROR : extensionFailedError(messageOf(err)));
    } finally {
      clearTimeout(timer);
    }
  }

  function generateKey() {
    setPending("generate");
    setError(null);
    try {
      activateAccount(PrivateKeyAccount.generateNew());
    } catch (err) {
      setPending(null);
      setError(messageOf(err));
    }
  }

  function loginWithKey() {
    if (!trimmedKey) return;
    setPending("key");
    setError(null);
    try {
      activateAccount(PrivateKeyAccount.fromKey(trimmedKey));
    } catch {
      // The input keeps its value so a typo can be fixed.
      setPending(null);
      setError(INVALID_KEY_ERROR);
    }
  }

  function selectIdentity(account: IAccount) {
    setError(null);
    activateAccount(account);
  }

  function removeIdentity(account: IAccount) {
    // The gate only renders without an active account, so removal never touches the session.
    manager.removeAccount(account);
    setConfirmingId(null);
  }

  return (
    <section className="card card-border border-base-300 bg-base-100">
      <div className="card-body gap-6 p-6">
        <div className="flex flex-col gap-2">
          <h2 className="text-xl font-semibold leading-tight">
            {exampleId
              ? (
                <>
                  {HEADING_FOR_EXAMPLE}
                  <span className="font-mono">{exampleId}</span>
                </>
              )
              : HEADING}
          </h2>
          <p className="text-base-content/70">{BODY}</p>
        </div>

        {restoreFailed && (
          <div role="alert" className="alert alert-warning">
            {RESTORE_WARNING}
          </div>
        )}

        {accounts.length > 0 && (
          <div className="flex flex-col gap-2">
            <h3 className="text-sm font-semibold text-base-content/70">{SAVED_LABEL}</h3>
            <ul className="flex flex-col gap-2">
              {accounts.map((account) => {
                const shortNpub = npubLabel(account.pubkey).short;
                return (
                  <li key={account.id} className="flex items-center gap-2">
                    {confirmingId === account.id
                      ? (
                        <>
                          <p className="text-sm">{removeConfirmation(shortNpub)}</p>
                          <button
                            type="button"
                            className="btn btn-error"
                            disabled={busy}
                            onClick={() => removeIdentity(account)}
                          >
                            {REMOVE_CONFIRM_LABEL}
                          </button>
                          <button
                            type="button"
                            className="btn btn-ghost"
                            disabled={busy}
                            onClick={() => setConfirmingId(null)}
                          >
                            {KEEP_LABEL}
                          </button>
                        </>
                      )
                      : (
                        <>
                          <span className="badge">{accountTypeLabel(account.type)}</span>
                          <span className="font-mono text-sm">{shortNpub}</span>
                          <button
                            type="button"
                            className="btn ml-auto"
                            disabled={busy}
                            onClick={() => selectIdentity(account)}
                          >
                            {USE_LABEL}
                          </button>
                          <button
                            type="button"
                            className="btn btn-ghost text-error"
                            disabled={busy}
                            onClick={() => setConfirmingId(account.id)}
                          >
                            {REMOVE_LABEL}
                          </button>
                        </>
                      )}
                  </li>
                );
              })}
            </ul>
          </div>
        )}

        <button type="button" className="btn btn-primary w-full" disabled={busy} onClick={loginWithExtension}>
          {pending === "extension"
            ? (
              <>
                <span className="loading loading-spinner" />
                {EXTENSION_PENDING_LABEL}
              </>
            )
            : EXTENSION_LABEL}
        </button>

        <div className="alert alert-warning">{STORAGE_DISCLOSURE}</div>

        <button type="button" className="btn btn-outline w-full" disabled={busy} onClick={generateKey}>
          {GENERATE_LABEL}
        </button>

        <form
          className="flex flex-col gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            loginWithKey();
          }}
        >
          <label htmlFor="login-key" className="text-sm">
            {KEY_FIELD_LABEL}
          </label>
          <div className="join w-full">
            <input
              id="login-key"
              type="password"
              autoComplete="off"
              spellCheck={false}
              className="input join-item w-full font-mono"
              placeholder={KEY_PLACEHOLDER}
              value={keyInput}
              disabled={busy}
              onChange={(event) => setKeyInput(event.target.value)}
            />
            <button type="submit" className="btn btn-outline join-item" disabled={busy || !trimmedKey}>
              {KEY_SUBMIT_LABEL}
            </button>
          </div>
        </form>

        {error && (
          <div role="alert" className="alert alert-error">
            {error}
          </div>
        )}
      </div>
    </section>
  );
}
