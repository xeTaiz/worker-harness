// Pure formatters. All timestamps are Unix seconds (float), matching the API.

const MINUTE = 60;
const HOUR = 3600;
const DAY = 86400;

/** Two-unit human duration: "45s", "12m", "3m 05s", "2h 07m", "4d 3h". */
export function formatDuration(seconds) {
  if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return "—";
  const total = Math.round(seconds);
  if (total < MINUTE) return `${total}s`;
  if (total < HOUR) {
    const minutes = Math.floor(total / MINUTE);
    const rest = total % MINUTE;
    return rest ? `${minutes}m ${String(rest).padStart(2, "0")}s` : `${minutes}m`;
  }
  if (total < DAY) {
    const hours = Math.floor(total / HOUR);
    const minutes = Math.floor((total % HOUR) / MINUTE);
    return minutes ? `${hours}h ${String(minutes).padStart(2, "0")}m` : `${hours}h`;
  }
  const days = Math.floor(total / DAY);
  const hours = Math.floor((total % DAY) / HOUR);
  return hours ? `${days}d ${hours}h` : `${days}d`;
}

/** Single coarse unit for "ago"/"in" phrases. */
function coarse(seconds) {
  if (seconds < MINUTE) return `${Math.floor(seconds)}s`;
  if (seconds < HOUR) return `${Math.floor(seconds / MINUTE)}m`;
  if (seconds < DAY) return `${Math.floor(seconds / HOUR)}h`;
  return `${Math.floor(seconds / DAY)}d`;
}

export function relativeTime(timestamp, now) {
  if (timestamp == null) return "never";
  const delta = now - timestamp;
  if (Math.abs(delta) < 10) return "just now";
  return delta > 0 ? `${coarse(delta)} ago` : `in ${coarse(-delta)}`;
}

/** Estimated start of a queued job; `null` means the server cannot estimate it. */
export function formatEta(etaStart, now) {
  if (etaStart == null) return "unknown";
  if (etaStart <= now) return "now";
  return `in ${formatDuration(etaStart - now)}`;
}

export function formatTimestamp(timestamp) {
  if (timestamp == null) return "—";
  return new Date(timestamp * 1000).toLocaleString();
}

export function nowSeconds() {
  return Date.now() / 1000;
}
