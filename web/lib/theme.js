// Light/dark theme: follows the system until the user picks one; the choice is
// stored in localStorage. lib/theme-init.js applies it before first paint.
export const THEME_KEY = "wh-theme";
const MODES = ["system", "light", "dark"];
const LABELS = { system: "Theme: system", light: "Theme: light", dark: "Theme: dark" };
const ICONS = { system: "◐", light: "☀", dark: "☾" };

/** Stored preference; anything unexpected means "system". */
export function normalizeMode(value) {
  return value === "light" || value === "dark" ? value : "system";
}

/** Toggle cycle system → light → dark → system. */
export function nextMode(mode) {
  return MODES[(MODES.indexOf(normalizeMode(mode)) + 1) % MODES.length];
}

export function resolveTheme(mode, systemPrefersLight) {
  const normalized = normalizeMode(mode);
  if (normalized !== "system") return normalized;
  return systemPrefersLight ? "light" : "dark";
}

function readMode() {
  try { return normalizeMode(localStorage.getItem(THEME_KEY)); } catch { return "system"; }
}

function writeMode(mode) {
  try {
    if (mode === "system") localStorage.removeItem(THEME_KEY);
    else localStorage.setItem(THEME_KEY, mode);
  } catch { /* private mode: the choice lasts for this page only */ }
}

/** Wires the header toggle button (`#theme-toggle`) and follows system changes. */
export function startThemeToggle(button = document.getElementById("theme-toggle")) {
  const media = window.matchMedia("(prefers-color-scheme: light)");
  let mode = readMode();
  const apply = () => {
    const theme = resolveTheme(mode, media.matches);
    document.documentElement.dataset.theme = theme;
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", theme === "light" ? "#f5f7fb" : "#090d14");
    if (button) {
      button.textContent = ICONS[mode];
      button.title = `${LABELS[mode]} (click to change)`;
      button.setAttribute("aria-label", button.title);
    }
  };
  media.addEventListener("change", apply);
  button?.addEventListener("click", () => {
    mode = nextMode(mode);
    writeMode(mode);
    apply();
  });
  apply();
}
