/**
 * Example shell with lazy routes and Vite's SPA fallback for deep links.
 * Gate imports on login because module-level signers are fixed until reload.
 * Route changes restart effect-owned engines but retain module-level stores.
 * Omit StrictMode to avoid extra development stop/start cycles for client effects.
 */
/// <reference types="vite/client" />
import { Component, type ReactNode, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter, Link, NavLink, Route, Routes, useLocation } from "react-router";
import "./index.css";
import { type ExampleEntry, EXAMPLES } from "./examples.ts";
import { Login } from "./login.tsx";
import { accountTypeLabel, logout, manager, npubLabel, pubkey$ } from "./session.ts";

// Copywriting Contract strings (UI-SPEC). One unbroken literal each, so `deno fmt` never wraps them.
const APP_TITLE = "Concord Examples";
const NOT_LOGGED_IN = "Not logged in";
const LOG_OUT_LABEL = "Log out";
const NAV_TITLE = "Examples";
const INDEX_HEADING = "Pick an example";
const INDEX_INTRO =
  "Each example imports @applesauce/concord from the local ./src tree, so library edits reload here. Each example keeps its own event store and relay pool for the session, and its clients and history walks restart when you reopen it.";
const LOADING_PREFIX = "Loading ";
const ROUTE_ERROR_INFIX = " failed to load: ";
const ROUTE_ERROR_SUFFIX =
  ". Check the dev-server terminal and browser console for the failing import, fix it, then reload.";
const RELOAD_LABEL = "Reload page";
const NOT_FOUND_BODY = "The shell has six examples. Pick one from the list, or go back to the overview.";
const BACK_LABEL = "Back to all examples";

/** Not-found heading naming the unmatched path. */
function notFoundHeading(pathname: string): string {
  return `No example at ${pathname}`;
}

/**
 * Header identity control (UI-SPEC section 1). Reads the active account once per render;
 * identity is fixed for the page's lifetime (D-49). No profile lookup: that would need a
 * shell-owned store and pool, which EX-10 leaves to each example.
 */
function IdentityControl() {
  const active = manager.active;
  if (!active) return <span className="text-sm text-base-content/70">{NOT_LOGGED_IN}</span>;

  const npub = npubLabel(active.pubkey);
  return (
    <>
      <span className="badge">{accountTypeLabel(active.type)}</span>
      <span className="font-mono text-sm" title={npub.full}>
        {npub.short}
      </span>
      <button type="button" className="btn btn-ghost" onClick={() => logout()}>
        {LOG_OUT_LABEL}
      </button>
    </>
  );
}

/** Padded page wrapper for shell pages. Never wraps a rendered example, which ships its own root padding. */
function PageWrapper({ children }: { children: ReactNode }) {
  return <div className="mx-auto flex w-full max-w-3xl flex-col gap-8 p-8">{children}</div>;
}

/**
 * Per-route error boundary (UI-SPEC section 4), keyed by example id. A broken import or render
 * blanks only its own pane, so the header and nav stay usable (T-04-16).
 */
class RouteErrorBoundary extends Component<{ id: string; children: ReactNode }, { error: Error | null }> {
  override state: { error: Error | null } = { error: null };

  static getDerivedStateFromError(error: unknown): { error: Error } {
    return { error: error instanceof Error ? error : new Error(String(error)) };
  }

  override render() {
    const { error } = this.state;
    if (!error) return this.props.children;

    return (
      <PageWrapper>
        <div role="alert" className="alert alert-error flex-col items-start gap-2">
          <p>
            <span className="font-mono">{this.props.id}</span>
            {ROUTE_ERROR_INFIX}
            {error.message}
            {ROUTE_ERROR_SUFFIX}
          </p>
          {/* The only reload in shell components besides identity changes in session.ts. */}
          <button type="button" className="btn" onClick={() => location.reload()}>
            {RELOAD_LABEL}
          </button>
        </div>
      </PageWrapper>
    );
  }
}

/**
 * One example route. Without a session it renders the login gate and never renders
 * `entry.page`, so the example's `import()` does not run (D-47, D-49, T-04-14).
 */
function ExampleRoute({ entry }: { entry: ExampleEntry }) {
  if (pubkey$.value === null) {
    return (
      <PageWrapper>
        <Login exampleId={entry.id} />
      </PageWrapper>
    );
  }

  const Page = entry.page;
  return (
    <RouteErrorBoundary key={entry.id} id={entry.id}>
      <Suspense
        fallback={
          <div className="flex items-center gap-2 p-8 text-sm text-base-content/70">
            <span className="loading loading-spinner" />
            {LOADING_PREFIX}
            <span className="font-mono">{entry.id}</span>…
          </div>
        }
      >
        <Page />
      </Suspense>
    </RouteErrorBoundary>
  );
}

/** Index page at / (UI-SPEC section 3). Descriptions need no signer, so it renders either way. */
function IndexPage() {
  return (
    <PageWrapper>
      {pubkey$.value === null && <Login />}
      <header className="flex flex-col gap-2">
        <h1 className="text-2xl font-semibold leading-tight">{INDEX_HEADING}</h1>
        <p className="text-base-content/70">{INDEX_INTRO}</p>
      </header>
      <ul className="grid grid-cols-1 gap-4 md:grid-cols-2">
        {EXAMPLES.map((entry) => (
          <li key={entry.id}>
            <Link
              to={"/" + entry.id}
              className="card card-border h-full border-base-300 bg-base-100 transition-colors hover:border-primary focus-visible:border-primary"
            >
              <div className="card-body gap-2 p-6">
                <h2 className="font-mono text-xl font-semibold leading-tight">{entry.id}</h2>
                <p className="text-base-content/70">{entry.description}</p>
              </div>
            </Link>
          </li>
        ))}
      </ul>
    </PageWrapper>
  );
}

/** Not-found page for any unmatched path (UI-SPEC section 5). */
function NotFound() {
  const { pathname } = useLocation();
  return (
    <PageWrapper>
      <h1 className="text-2xl font-semibold leading-tight">{notFoundHeading(pathname)}</h1>
      <p className="text-base-content/70">{NOT_FOUND_BODY}</p>
      <Link to="/" className="btn btn-outline self-start">
        {BACK_LABEL}
      </Link>
    </PageWrapper>
  );
}

/** App frame: header, a nav rendered on every route (D-56, EX-02), and the routed main pane. */
function Shell() {
  return (
    <div className="flex min-h-screen flex-col bg-base-100 text-base-content">
      <header className="navbar gap-4 border-b border-base-300 bg-base-200 px-6">
        <Link to="/" className="text-xl font-semibold leading-tight">
          {APP_TITLE}
        </Link>
        <div className="ml-auto flex items-center gap-2">
          <IdentityControl />
        </div>
      </header>
      <div className="flex flex-1 flex-col md:flex-row">
        <nav
          aria-label="Examples"
          className="shrink-0 border-b border-base-300 bg-base-200 md:sticky md:top-0 md:w-56 md:self-start md:border-r md:border-b-0"
        >
          <ul className="menu menu-horizontal w-full md:menu-vertical">
            <li className="menu-title hidden md:block">{NAV_TITLE}</li>
            {EXAMPLES.map((entry) => (
              <li key={entry.id}>
                <NavLink
                  to={"/" + entry.id}
                  className={({ isActive }) => isActive ? "font-mono menu-active" : "font-mono"}
                >
                  {entry.id}
                </NavLink>
              </li>
            ))}
          </ul>
        </nav>
        <main className="min-w-0 flex-1">
          <Routes>
            <Route path="/" element={<IndexPage />} />
            {EXAMPLES.map((entry) => (
              <Route key={entry.id} path={"/" + entry.id} element={<ExampleRoute entry={entry} />} />
            ))}
            <Route path="*" element={<NotFound />} />
          </Routes>
        </main>
      </div>
    </div>
  );
}

// Vite serves the app under `base` (VITE_BASE in vite.config.ts) and exposes it as BASE_URL.
// Routes are declared from `/`, so the router strips the same prefix before matching (WR-07).
createRoot(document.getElementById("root")!).render(
  <BrowserRouter basename={import.meta.env.BASE_URL}>
    <Shell />
  </BrowserRouter>,
);
