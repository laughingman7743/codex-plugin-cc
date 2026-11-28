#!/usr/bin/env node

import fs from "node:fs";
import process from "node:process";

import { terminateProcessTree } from "./lib/process.mjs";
import { BROKER_ENDPOINT_ENV } from "./lib/app-server.mjs";
import {
  clearBrokerSession,
  listSessionBrokerStates,
  LOG_FILE_ENV,
  loadBrokerSession,
  PID_FILE_ENV,
  resolveBrokerSessionId,
  sendBrokerShutdown,
  shutdownBroker,
  teardownBrokerSession
} from "./lib/broker-lifecycle.mjs";
import { resolveStateFile, updateState } from "./lib/state.mjs";
import { TRANSCRIPT_PATH_ENV } from "./lib/claude-session-transfer.mjs";
import { resolveWorkspaceRoot } from "./lib/workspace.mjs";

export const SESSION_ID_ENV = "CODEX_COMPANION_SESSION_ID";
const PLUGIN_DATA_ENV = "CLAUDE_PLUGIN_DATA";

function readHookInput() {
  const raw = fs.readFileSync(0, "utf8").trim();
  if (!raw) {
    return {};
  }
  return JSON.parse(raw);
}

function shellEscape(value) {
  return `'${String(value).replace(/'/g, `'\"'\"'`)}'`;
}

function appendEnvVar(name, value) {
  if (!process.env.CLAUDE_ENV_FILE || value == null || value === "") {
    return;
  }
  fs.appendFileSync(process.env.CLAUDE_ENV_FILE, `export ${name}=${shellEscape(value)}\n`, "utf8");
}

function cleanupSessionJobs(workspace, sessionId) {
  if (!workspace || !sessionId) {
    return;
  }

  if (!fs.existsSync(resolveStateFile(workspace))) {
    return;
  }

  updateState(workspace, (state) => {
    const removedJobs = state.jobs.filter((job) => job.sessionId === sessionId);
    for (const job of removedJobs) {
      const stillRunning = job.status === "queued" || job.status === "running";
      if (!stillRunning) {
        continue;
      }
      try {
        terminateProcessTree(job.pid ?? Number.NaN);
      } catch {
        // Ignore teardown failures during session shutdown.
      }
    }
    state.jobs = state.jobs.filter((job) => job.sessionId !== sessionId);
  });
}

function handleSessionStart(input) {
  appendEnvVar(SESSION_ID_ENV, input.session_id);
  appendEnvVar(TRANSCRIPT_PATH_ENV, input.transcript_path);
  appendEnvVar(PLUGIN_DATA_ENV, process.env[PLUGIN_DATA_ENV]);
}

async function handleLegacySessionEnd(cwd, sessionId) {
  // No session id is known: keep the original behavior of tearing down the
  // workspace's shared broker.
  const brokerSession =
    loadBrokerSession(cwd, null) ??
    (process.env[BROKER_ENDPOINT_ENV]
      ? {
          endpoint: process.env[BROKER_ENDPOINT_ENV],
          pidFile: process.env[PID_FILE_ENV] ?? null,
          logFile: process.env[LOG_FILE_ENV] ?? null
        }
      : null);
  const brokerEndpoint = brokerSession?.endpoint ?? null;

  if (brokerEndpoint) {
    await sendBrokerShutdown(brokerEndpoint);
  }

  cleanupSessionJobs(cwd, sessionId);
  teardownBrokerSession({
    endpoint: brokerEndpoint,
    pidFile: brokerSession?.pidFile ?? null,
    logFile: brokerSession?.logFile ?? null,
    sessionDir: brokerSession?.sessionDir ?? null,
    pid: brokerSession?.pid ?? null,
    killProcess: terminateProcessTree
  });
  clearBrokerSession(cwd, null);
}

async function handleSessionEnd(input) {
  const cwd = input.cwd || process.cwd();
  const sessionId = resolveBrokerSessionId(input.session_id || process.env[SESSION_ID_ENV] || null);
  if (!sessionId) {
    await handleLegacySessionEnd(cwd, null);
    return;
  }

  // Only tear down brokers owned by the ending session. Other Claude sessions
  // in the same workspace keep their own brokers and in-flight jobs. Brokers
  // the session started in other workspaces (e.g. git worktrees) are included.
  const brokers = listSessionBrokerStates(sessionId);
  const workspaces = new Set([cwd]);
  for (const { stateFile, session } of brokers) {
    if (session?.cwd) {
      workspaces.add(session.cwd);
    }
    await shutdownBroker(stateFile, session, { killProcess: terminateProcessTree });
  }

  for (const workspace of workspaces) {
    cleanupSessionJobs(workspace, sessionId);
  }
}

async function main() {
  const input = readHookInput();
  const eventName = process.argv[2] ?? input.hook_event_name ?? "";

  if (eventName === "SessionStart") {
    handleSessionStart(input);
    return;
  }

  if (eventName === "SessionEnd") {
    await handleSessionEnd(input);
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
