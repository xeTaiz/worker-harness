// Same-origin API wrapper for cookie sessions (CONTRACTS §3).

export const API_BASE = "/api/v1";
const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

export class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

/**
 * Fetch init for one request. Mutations carry the session's CSRF token when one
 * exists; public mutations (login) have none and the server needs none.
 */
export function buildRequestInit(method, body, csrfToken) {
  const upper = method.toUpperCase();
  const headers = { accept: "application/json" };
  if (body !== undefined) headers["content-type"] = "application/json";
  if (!SAFE_METHODS.has(upper) && csrfToken) headers["X-CSRF-Token"] = csrfToken;
  const init = { method: upper, headers, credentials: "same-origin", cache: "no-store" };
  if (body !== undefined) init.body = JSON.stringify(body);
  return init;
}

function describeValidation(items) {
  const parts = items.map((item) => {
    const where = Array.isArray(item?.loc) ? item.loc.filter((part) => part !== "body").join(".") : "";
    const message = item?.msg ?? "invalid value";
    return where ? `${where}: ${message}` : message;
  });
  return parts.length ? parts.join("; ") : "Invalid input.";
}

/** Turns an error response body into `{code, message}`. */
export function extractError(status, payload, statusText = "") {
  const detail = payload && typeof payload === "object" ? payload.detail : undefined;
  if (detail && typeof detail === "object" && !Array.isArray(detail) && typeof detail.message === "string") {
    return { code: typeof detail.code === "string" ? detail.code : null, message: detail.message };
  }
  if (Array.isArray(detail)) return { code: "VALIDATION_ERROR", message: describeValidation(detail) };
  if (typeof detail === "string" && detail) return { code: null, message: detail };
  if (status === 429) return { code: "RATE_LIMITED", message: "Too many attempts. Wait a minute and try again." };
  return { code: null, message: `${status} ${statusText}`.trim() || "Request failed." };
}

/**
 * Creates the request function. `session` supplies the CSRF token;
 * `onUnauthorized` fires on 401 so the page can drop its identity.
 */
export function createApi({ fetchImpl, session, onUnauthorized = () => {} }) {
  return async function request(path, { method = "GET", body } = {}) {
    const response = await fetchImpl(`${API_BASE}${path}`, buildRequestInit(method, body, session.csrfToken));
    if (!response.ok) {
      let payload = null;
      try { payload = await response.json(); } catch { payload = null; }
      const { code, message } = extractError(response.status, payload, response.statusText);
      if (response.status === 401) onUnauthorized();
      throw new ApiError(response.status, code, message);
    }
    if (response.status === 204) return null;
    return response.json();
  };
}

/** Builds `?a=1&b=2` from defined values only. */
export function query(params) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== "") search.set(key, String(value));
  }
  const text = search.toString();
  return text ? `?${text}` : "";
}
