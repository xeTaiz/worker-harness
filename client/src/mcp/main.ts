#!/usr/bin/env bun
/**
 * stdio entry: `bun /path/to/client/src/mcp/main.ts --client-key NAME`.
 * NAME keeps the event recipient and cursor stable across restarts of the
 * same Claude Code client. stdout carries only MCP frames; diagnostics go to stderr.
 */
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { startMcpServer } from "./server.ts";

export function parseClientKey(args: string[]): string {
  if (args.length !== 2 || args[0] !== "--client-key" || !args[1]?.trim() || args[1].startsWith("--")) {
    throw new Error("Usage: wh-mcp --client-key NAME");
  }
  return args[1];
}

if (import.meta.main) {
  try {
    const clientKey = parseClientKey(process.argv.slice(2));
    const running = await startMcpServer(new StdioServerTransport(), { sessionKey: `mcp:${clientKey}` });
    const shutdown = () => void running.close().finally(() => process.exit(0));
    process.once("SIGINT", shutdown);
    process.once("SIGTERM", shutdown);
    process.stdin.once("end", shutdown);
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
