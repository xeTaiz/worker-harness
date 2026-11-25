// Tests must never see the developer's real Worker Harness config, key or state.
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

process.env.HOME = mkdtempSync(join(tmpdir(), "wh-client-test-home-"));
process.env.XDG_STATE_HOME = join(process.env.HOME, "state");
for (const key of ["WH_API_KEY", "WH_API_KEY_FILE", "WH_ORCHESTRATOR_URL"]) delete process.env[key];
