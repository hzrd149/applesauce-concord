/**
 * Shared example session. Keys persist unencrypted in `localStorage`;
 * identity changes reload the page to discard engines using the old signer.
 * Restore before subscribing to persistence so the initial `[]` cannot erase saved accounts.
 */
import { AccountManager, type IAccount, type SerializedAccount } from "applesauce-accounts";
import { registerCommonAccountTypes } from "applesauce-accounts/accounts";
import { npubEncode } from "applesauce-core/helpers";
import type { ISigner } from "applesauce-signers";
import { BehaviorSubject } from "rxjs";

// Include User getter types for every example, even when checked individually.
import "./concord-user-augmentation.ts";

const ACCOUNTS_KEY = "concord-examples:accounts";
const ACTIVE_KEY = "concord-examples:active";

/** The single account manager for the examples app, with the common account types registered. */
export const manager = new AccountManager();
registerCommonAccountTypes(manager);

/** Restores saved accounts and the active account. Returns true when the saved data was unreadable. */
function restoreSession(): boolean {
  try {
    manager.fromJSON(JSON.parse(localStorage.getItem(ACCOUNTS_KEY) || "[]"), true);
    const id = localStorage.getItem(ACTIVE_KEY);
    const account = id ? manager.getAccount(id) : undefined;
    if (account) manager.setActive(account);
    return false;
  } catch (err) {
    console.error("Failed to restore saved accounts", err);
    localStorage.removeItem(ACCOUNTS_KEY);
    localStorage.removeItem(ACTIVE_KEY);
    return true;
  }
}

/** True when saved accounts could not be restored and were cleared; the shell shows a warning. */
export const restoreFailed = restoreSession();

/** Account ids this tab last held; an id that drops out was removed in this tab. */
let heldIds = new Set(manager.accounts.map((account) => account.id));

/** Account ids removed in this tab, which a merge must not bring back from storage. */
const removedIds = new Set<string>();

/** The saved account list, with missing or unreadable data read as empty. */
function readSavedAccounts(): SerializedAccount[] {
  try {
    const saved: unknown = JSON.parse(localStorage.getItem(ACCOUNTS_KEY) || "[]");
    return Array.isArray(saved) ? saved : [];
  } catch {
    return [];
  }
}

// Persistence subscribes only after restore (Pitfall 5). Both live for the page's lifetime.
// Each tab restores once at load, so writing only this tab's list would erase keys another tab
// saved since then, and a generated key exists nowhere else (WR-05). The write therefore merges
// this tab's accounts with every saved entry this tab neither holds nor removed.
manager.accounts$.subscribe((accounts) => {
  const ids = new Set(accounts.map((account) => account.id));
  for (const id of heldIds) if (!ids.has(id)) removedIds.add(id);
  for (const id of ids) removedIds.delete(id);
  heldIds = ids;

  const own = manager.toJSON(true);
  const ownIds = new Set(own.map((saved) => saved.id));
  const others = readSavedAccounts().filter((saved) => !ownIds.has(saved.id) && !removedIds.has(saved.id));
  localStorage.setItem(ACCOUNTS_KEY, JSON.stringify([...own, ...others]));
});
manager.active$.subscribe((account) => {
  if (account) localStorage.setItem(ACTIVE_KEY, account.id);
  else localStorage.removeItem(ACTIVE_KEY);
});

/** The active account's signer, fixed for the page's lifetime (D-49). Never nexted. */
export const signer$ = new BehaviorSubject<ISigner | null>(manager.active?.signer ?? null);

/** The active account's hex pubkey, fixed for the page's lifetime (D-49). Never nexted. */
export const pubkey$ = new BehaviorSubject<string | null>(manager.active?.pubkey ?? null);

/**
 * Makes `account` the active identity and reloads the page (D-49). An existing account with
 * the same type and pubkey is reused, so repeated logins do not pile up duplicates.
 */
export function activateAccount(account: IAccount): void {
  const existing = manager.accounts.find((saved) => saved.type === account.type && saved.pubkey === account.pubkey);
  const target = existing ?? account;
  if (!existing) manager.addAccount(account);
  manager.setActive(target);
  location.reload();
}

/** Clears the active account (saved accounts are kept) and reloads the page (D-49). */
export function logout(): void {
  manager.clearActive();
  location.reload();
}

/** Human label for an account type (UI-SPEC section 1). Unknown types are returned unchanged. */
export function accountTypeLabel(type: string): string {
  if (type === "extension") return "Extension";
  if (type === "nsec") return "Local key";
  return type;
}

/** The full npub and its short form: the first 10 characters, an ellipsis, then the last 4 (UI-SPEC section 1). */
export function npubLabel(pubkey: string): { full: string; short: string } {
  const full = npubEncode(pubkey);
  return { full, short: `${full.slice(0, 10)}…${full.slice(-4)}` };
}
