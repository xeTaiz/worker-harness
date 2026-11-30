// Classic (non-module) script loaded synchronously in <head> so the stored or
// system theme is applied before first paint. Logic mirrors lib/theme.js.
(function () {
  var stored = null;
  try { stored = localStorage.getItem("wh-theme"); } catch (error) { stored = null; }
  var system = window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark";
  document.documentElement.dataset.theme = stored === "light" || stored === "dark" ? stored : system;
})();
