// Cookie session state shared by the user and admin pages.
import { ApiError, createApi } from "./api.js";

export function createSession({ onSignedOut }) {
  const session = { user: null, csrfToken: "" };
  const clear = () => {
    const wasSignedIn = session.user !== null;
    session.user = null;
    session.csrfToken = "";
    if (wasSignedIn) onSignedOut();
  };
  const api = createApi({ fetchImpl: (...args) => fetch(...args), session, onUnauthorized: clear });

  const accept = (identity) => {
    session.user = identity.user;
    session.csrfToken = identity.csrf_token;
  };

  return {
    api,
    get user() { return session.user; },
    async restore() {
      try { accept(await api("/auth/me")); }
      catch (error) { if (!(error instanceof ApiError && error.status === 401)) throw error; }
      return session.user;
    },
    async login(username, password) {
      accept(await api("/auth/login", { method: "POST", body: { username, password } }));
      return session.user;
    },
    async logout() {
      try { await api("/auth/logout", { method: "POST" }); }
      finally { clear(); }
    },
    clear,
  };
}
