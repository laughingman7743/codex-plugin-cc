import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import process from "node:process";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { createBrokerEndpoint, parseBrokerEndpoint } from "./broker-endpoint.mjs";
import { resolveStateDir, resolveStateRoot } from "./state.mjs";

export const PID_FILE_ENV = "CODEX_COMPANION_APP_SERVER_PID_FILE";
export const LOG_FILE_ENV = "CODEX_COMPANION_APP_SERVER_LOG_FILE";
export const BROKER_IDLE_TIMEOUT_ENV = "CODEX_COMPANION_BROKER_IDLE_TIMEOUT_MS";
const SESSION_ID_ENV = "CODEX_COMPANION_SESSION_ID";
const SHARED_BROKER_STATE_FILE = "broker.json";

/**
 * Brokers are scoped to one Claude session per workspace. A shared broker
 * let one session's SessionEnd hook shut down the runtime that another
 * session's in-flight jobs were streaming through. The legacy shared file is
 * only used when no session id is known (for example outside Claude Code).
 */
export function resolveBrokerSessionId(sessionId = undefined, env = process.env) {
  const value = sessionId === undefined ? env?.[SESSION_ID_ENV] : sessionId;
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

function brokerStateFileName(sessionId) {
  if (!sessionId) {
    return SHARED_BROKER_STATE_FILE;
  }
  return `broker-${sessionId.replace(/[^A-Za-z0-9._-]+/g, "_")}.json`;
}

export function createBrokerSessionDir(prefix = "cxc-") {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function connectToEndpoint(endpoint) {
  const target = parseBrokerEndpoint(endpoint);
  return net.createConnection({ path: target.path });
}

export async function waitForBrokerEndpoint(endpoint, timeoutMs = 2000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const ready = await new Promise((resolve) => {
      const socket = connectToEndpoint(endpoint);
      socket.on("connect", () => {
        socket.end();
        resolve(true);
      });
      socket.on("error", () => resolve(false));
    });
    if (ready) {
      return true;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  return false;
}

export async function sendBrokerShutdown(endpoint, timeoutMs = 1000) {
  await new Promise((resolve) => {
    const socket = connectToEndpoint(endpoint);
    // Never let an unresponsive broker stall the SessionEnd hook.
    const timer = setTimeout(() => {
      socket.destroy();
      resolve();
    }, timeoutMs);
    timer.unref?.();
    socket.on("close", () => clearTimeout(timer));
    socket.setEncoding("utf8");
    socket.on("connect", () => {
      socket.write(`${JSON.stringify({ id: 1, method: "broker/shutdown", params: {} })}\n`);
    });
    socket.on("data", () => {
      socket.end();
      resolve();
    });
    socket.on("error", resolve);
    socket.on("close", resolve);
  });
}

export function spawnBrokerProcess({ scriptPath, cwd, endpoint, pidFile, logFile, stateFile = null, env = process.env }) {
  const logFd = fs.openSync(logFile, "a");
  const args = [scriptPath, "serve", "--endpoint", endpoint, "--cwd", cwd, "--pid-file", pidFile];
  if (stateFile) {
    args.push("--state-file", stateFile);
  }
  const child = spawn(process.execPath, args, {
    cwd,
    env,
    detached: true,
    stdio: ["ignore", logFd, logFd]
  });
  child.unref();
  fs.closeSync(logFd);
  return child;
}

export function resolveBrokerStateFile(cwd, sessionId = undefined) {
  return path.join(resolveStateDir(cwd), brokerStateFileName(resolveBrokerSessionId(sessionId)));
}

function readBrokerStateFile(stateFile) {
  if (!fs.existsSync(stateFile)) {
    return null;
  }

  try {
    return JSON.parse(fs.readFileSync(stateFile, "utf8"));
  } catch {
    return null;
  }
}

export function loadBrokerSession(cwd, sessionId = undefined) {
  return readBrokerStateFile(resolveBrokerStateFile(cwd, sessionId));
}

export function saveBrokerSession(cwd, session, sessionId = undefined) {
  const stateDir = resolveStateDir(cwd);
  fs.mkdirSync(stateDir, { recursive: true });
  fs.writeFileSync(resolveBrokerStateFile(cwd, sessionId), `${JSON.stringify(session, null, 2)}\n`, "utf8");
}

export function clearBrokerSession(cwd, sessionId = undefined) {
  removeBrokerStateFile(resolveBrokerStateFile(cwd, sessionId));
}

function removeBrokerStateFile(stateFile) {
  try {
    fs.unlinkSync(stateFile);
  } catch {
    // Ignore files that were already removed.
  }
}

/**
 * List every broker owned by `sessionId` across all workspaces (including git
 * worktrees, which each get their own state directory).
 */
export function listSessionBrokerStates(sessionId) {
  const resolved = resolveBrokerSessionId(sessionId);
  if (!resolved) {
    return [];
  }
  const fileName = brokerStateFileName(resolved);
  let entries;
  try {
    entries = fs.readdirSync(resolveStateRoot());
  } catch {
    return [];
  }

  const brokers = [];
  for (const entry of entries) {
    const stateFile = path.join(resolveStateRoot(), entry, fileName);
    const session = readBrokerStateFile(stateFile);
    if (session) {
      brokers.push({ stateFile, session });
    }
  }
  return brokers;
}

/**
 * Shut down one broker and remove its runtime files and state file.
 */
export async function shutdownBroker(stateFile, session, options = {}) {
  if (session?.endpoint) {
    await sendBrokerShutdown(session.endpoint);
  }
  teardownBrokerSession({
    endpoint: session?.endpoint ?? null,
    pidFile: session?.pidFile ?? null,
    logFile: session?.logFile ?? null,
    sessionDir: session?.sessionDir ?? null,
    pid: session?.pid ?? null,
    killProcess: options.killProcess ?? null
  });
  if (stateFile) {
    removeBrokerStateFile(stateFile);
  }
}

async function isBrokerEndpointReady(endpoint) {
  if (!endpoint) {
    return false;
  }
  try {
    return await waitForBrokerEndpoint(endpoint, 150);
  } catch {
    return false;
  }
}

export async function ensureBrokerSession(cwd, options = {}) {
  const sessionId = resolveBrokerSessionId(options.sessionId, options.env ?? process.env);
  const brokerStateFile = resolveBrokerStateFile(cwd, sessionId);
  const existing = loadBrokerSession(cwd, sessionId);
  if (existing && (await isBrokerEndpointReady(existing.endpoint))) {
    return existing;
  }

  if (existing) {
    teardownBrokerSession({
      endpoint: existing.endpoint ?? null,
      pidFile: existing.pidFile ?? null,
      logFile: existing.logFile ?? null,
      sessionDir: existing.sessionDir ?? null,
      pid: existing.pid ?? null,
      killProcess: options.killProcess ?? null
    });
    clearBrokerSession(cwd, sessionId);
  }

  const sessionDir = createBrokerSessionDir();
  const endpointFactory = options.createBrokerEndpoint ?? createBrokerEndpoint;
  const endpoint = endpointFactory(sessionDir, options.platform);
  const pidFile = path.join(sessionDir, "broker.pid");
  const logFile = path.join(sessionDir, "broker.log");
  const scriptPath =
    options.scriptPath ??
    fileURLToPath(new URL("../app-server-broker.mjs", import.meta.url));

  const child = spawnBrokerProcess({
    scriptPath,
    cwd,
    endpoint,
    pidFile,
    logFile,
    stateFile: brokerStateFile,
    env: options.env ?? process.env
  });

  const ready = await waitForBrokerEndpoint(endpoint, options.timeoutMs ?? 2000);
  if (!ready) {
    teardownBrokerSession({
      endpoint,
      pidFile,
      logFile,
      sessionDir,
      pid: child.pid ?? null,
      killProcess: options.killProcess ?? null
    });
    return null;
  }

  const session = {
    endpoint,
    pidFile,
    logFile,
    sessionDir,
    pid: child.pid ?? null,
    cwd,
    ...(sessionId ? { sessionId } : {})
  };
  saveBrokerSession(cwd, session, sessionId);
  return session;
}

export function teardownBrokerSession({ endpoint = null, pidFile, logFile, sessionDir = null, pid = null, killProcess = null }) {
  if (Number.isFinite(pid) && killProcess) {
    try {
      killProcess(pid);
    } catch {
      // Ignore missing or already-exited broker processes.
    }
  }

  if (pidFile && fs.existsSync(pidFile)) {
    fs.unlinkSync(pidFile);
  }

  if (logFile && fs.existsSync(logFile)) {
    fs.unlinkSync(logFile);
  }

  if (endpoint) {
    try {
      const target = parseBrokerEndpoint(endpoint);
      if (target.kind === "unix" && fs.existsSync(target.path)) {
        fs.unlinkSync(target.path);
      }
    } catch {
      // Ignore malformed or already-removed broker endpoints during teardown.
    }
  }

  const resolvedSessionDir = sessionDir ?? (pidFile ? path.dirname(pidFile) : logFile ? path.dirname(logFile) : null);
  if (resolvedSessionDir && fs.existsSync(resolvedSessionDir)) {
    try {
      fs.rmdirSync(resolvedSessionDir);
    } catch {
      // Ignore non-empty or missing directories.
    }
  }
}
