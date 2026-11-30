// Offline shell only. Network first so a deploy is visible on the next load;
// the cache is a fallback. API, auth and install traffic is never cached;
// tunnels and notebooks live on their own origins, outside this worker's scope.
const CACHE = "wh-shell-v2";
const SHELL = [
  "/", "/index.html", "/app.css", "/app.js", "/manifest.webmanifest", "/icon.svg",
  "/admin/", "/admin/index.html", "/admin/admin.js",
  "/lib/api.js", "/lib/board.js", "/lib/board-view.js", "/lib/dom.js", "/lib/format.js", "/lib/models.js",
  "/lib/session.js", "/lib/shell.js", "/lib/theme.js", "/lib/theme-init.js",
];
const SHELL_PATHS = new Set(SHELL);

self.addEventListener("install", (event) => {
  event.waitUntil(caches.open(CACHE).then((cache) => cache.addAll(SHELL)).then(() => self.skipWaiting()));
});

self.addEventListener("activate", (event) => {
  event.waitUntil(caches.keys()
    .then((keys) => Promise.all(keys.filter((key) => key !== CACHE).map((key) => caches.delete(key))))
    .then(() => self.clients.claim()));
});

self.addEventListener("fetch", (event) => {
  const url = new URL(event.request.url);
  if (event.request.method !== "GET" || url.origin !== self.location.origin) return;
  if (url.pathname.startsWith("/api/") || !SHELL_PATHS.has(url.pathname) || url.search) return;
  event.respondWith(fetch(event.request).then((response) => {
    if (response.ok && response.type === "basic") {
      const copy = response.clone();
      event.waitUntil(caches.open(CACHE).then((cache) => cache.put(event.request, copy)));
    }
    return response;
  }).catch(() => caches.match(event.request).then((cached) => cached ?? Response.error())));
});
