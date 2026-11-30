// Page shell: hash routing, navigation, polling, sign-in. Used by both pages.
import { ApiError } from "./api.js";
import { field, form, h, section, showError, showNotice } from "./dom.js";
import { createSession } from "./session.js";
import { startThemeToggle } from "./theme.js";

const POLL_MS = 5000;

/** Parses "#job/abc" into { name: "job", arg: "abc" }. */
export function parseHash(hash, fallback) {
  const [name, ...rest] = hash.replace(/^#\/?/, "").split("/");
  return { name: name || fallback, arg: rest.length ? decodeURIComponent(rest.join("/")) : null };
}

/**
 * routes: { name: { label?, auth: "public"|"user"|"admin", mount(ctx) } }.
 * mount may return a refresh function that is polled while the route is visible.
 */
export function startShell({ routes, fallback, signedInFallback }) {
  startThemeToggle();
  const view = document.getElementById("view");
  const nav = document.getElementById("nav");
  const connection = document.getElementById("connection");
  let generation = 0;
  let timer = null;
  let refresh = null;
  let currentRoute = null;

  const session = createSession({
    onSignedOut: () => {
      if (location.hash === "#login") void render();
      else location.hash = "login";
    },
  });

  function setConnection(online) {
    connection.classList.toggle("online", online);
    connection.title = online ? "Connected" : "Disconnected";
  }

  function allowed(route) {
    if (route.auth === "public") return true;
    if (!session.user) return false;
    return route.auth === "user" || session.user.is_admin;
  }

  function renderNav() {
    const links = Object.entries(routes)
      .filter(([, route]) => route.label && allowed(route))
      .map(([name, route]) => h("a", {
        href: `#${name}`, text: route.label, "aria-current": currentRoute === name ? "page" : null,
      }));
    if (session.user) {
      links.push(h("span", { class: "muted who", text: session.user.username }));
      links.push(h("button", {
        type: "button", class: "btn", text: "Log out",
        onclick: () => session.logout().catch(showError),
      }));
    } else {
      links.push(h("a", { href: "#login", text: "Sign in", "aria-current": currentRoute === "login" ? "page" : null }));
    }
    nav.replaceChildren(...links);
  }

  async function runRefresh(expected) {
    if (!refresh || document.hidden || expected !== generation) return;
    try {
      await refresh();
      if (expected === generation) setConnection(true);
    } catch (error) {
      if (expected !== generation) return;
      setConnection(false);
      if (!(error instanceof ApiError && error.status === 401)) showError(error);
    }
  }

  function schedule() {
    clearInterval(timer);
    timer = refresh ? setInterval(() => void runRefresh(generation), POLL_MS) : null;
  }

  function mountLogin() {
    if (session.user) { location.hash = signedInFallback; return; }
    view.append(section("Sign in", form([
      field("Username", "username", { required: true, autocomplete: "username", maxlength: 64 }),
      field("Password", "password", { type: "password", required: true, autocomplete: "current-password" }),
    ], "Sign in", async (values, element) => {
      try {
        await session.login(values.username, values.password);
        showNotice("");
        location.hash = signedInFallback;
      } finally { element.reset(); }
    })));
  }

  async function render() {
    generation += 1;
    const mine = generation;
    clearInterval(timer);
    refresh = null;
    view.replaceChildren();
    showNotice("");
    const { name, arg } = parseHash(location.hash, fallback);
    currentRoute = name;
    renderNav();
    if (name === "login") { mountLogin(); return; }
    const route = routes[name];
    if (!route) { location.hash = fallback; return; }
    if (!allowed(route)) {
      if (!session.user) location.hash = "login";
      else view.append(section("Not allowed", h("p", { text: "This page needs an administrator." })));
      return;
    }
    const ctx = { api: session.api, session, arg, view, isCurrent: () => mine === generation, rerender: () => void render() };
    try {
      refresh = (await route.mount(ctx)) ?? null;
    } catch (error) { showError(error); }
    if (mine !== generation) return;
    await runRefresh(mine);
    schedule();
  }

  window.addEventListener("hashchange", () => void render());
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) clearInterval(timer);
    else { void runRefresh(generation); schedule(); }
  });

  return (async () => {
    try { await session.restore(); }
    catch (error) { showError(error); }
    await render();
  })();
}
