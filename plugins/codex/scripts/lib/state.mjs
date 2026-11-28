import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { resolveWorkspaceRoot } from "./workspace.mjs";

const STATE_VERSION = 1;
const PLUGIN_DATA_ENV = "CLAUDE_PLUGIN_DATA";
const FALLBACK_STATE_ROOT_DIR = path.join(os.tmpdir(), "codex-companion");
const STATE_FILE_NAME = "state.json";
const STATE_LOCK_FILE_NAME = "state.lock";
const JOBS_DIR_NAME = "jobs";
const MAX_JOBS = 50;
const LOCK_RETRY_INTERVAL_MS = 10;
const LOCK_STALE_MS = 10000;
const LOCK_ACQUIRE_TIMEOUT_MS = 15000;

// Re-entrancy counters for locks held by this process, keyed by lock path.
const heldLocks = new Map();
const sleepBuffer = new Int32Array(new SharedArrayBuffer(4));

function nowIso() {
  return new Date().toISOString();
}

function defaultState() {
  return {
    version: STATE_VERSION,
    config: {
      stopReviewGate: false
    },
    jobs: []
  };
}

export function resolveStateDir(cwd) {
  const workspaceRoot = resolveWorkspaceRoot(cwd);
  let canonicalWorkspaceRoot = workspaceRoot;
  try {
    canonicalWorkspaceRoot = fs.realpathSync.native(workspaceRoot);
  } catch {
    canonicalWorkspaceRoot = workspaceRoot;
  }

  const slugSource = path.basename(workspaceRoot) || "workspace";
  const slug = slugSource.replace(/[^a-zA-Z0-9._-]+/g, "-").replace(/^-+|-+$/g, "") || "workspace";
  const hash = createHash("sha256").update(canonicalWorkspaceRoot).digest("hex").slice(0, 16);
  return path.join(resolveStateRoot(), `${slug}-${hash}`);
}

export function resolveStateRoot() {
  const pluginDataDir = process.env[PLUGIN_DATA_ENV];
  return pluginDataDir ? path.join(pluginDataDir, "state") : FALLBACK_STATE_ROOT_DIR;
}

export function resolveStateFile(cwd) {
  return path.join(resolveStateDir(cwd), STATE_FILE_NAME);
}

export function resolveJobsDir(cwd) {
  return path.join(resolveStateDir(cwd), JOBS_DIR_NAME);
}

export function ensureStateDir(cwd) {
  fs.mkdirSync(resolveJobsDir(cwd), { recursive: true });
}

function sleepSync(ms) {
  Atomics.wait(sleepBuffer, 0, 0, ms);
}

function isProcessAlive(pid) {
  if (!Number.isFinite(pid) || pid <= 0) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error?.code === "EPERM";
  }
}

function isLockStale(lockFile) {
  try {
    const stat = fs.statSync(lockFile);
    if (Date.now() - stat.mtimeMs > LOCK_STALE_MS) {
      return true;
    }
    const ownerPid = Number.parseInt(fs.readFileSync(lockFile, "utf8"), 10);
    return Number.isFinite(ownerPid) && !isProcessAlive(ownerPid);
  } catch {
    // The lock vanished or is unreadable; let the next attempt decide.
    return false;
  }
}

function acquireLock(lockFile) {
  const deadline = Date.now() + LOCK_ACQUIRE_TIMEOUT_MS;
  for (;;) {
    try {
      const fd = fs.openSync(lockFile, "wx");
      try {
        fs.writeSync(fd, `${process.pid}\n`);
      } finally {
        fs.closeSync(fd);
      }
      return;
    } catch (error) {
      if (error?.code !== "EEXIST") {
        throw error;
      }
    }

    if (isLockStale(lockFile) || Date.now() > deadline) {
      // Break a lock left behind by a dead or hung process.
      try {
        fs.unlinkSync(lockFile);
      } catch {
        // Another process may have removed it first.
      }
      continue;
    }
    sleepSync(LOCK_RETRY_INTERVAL_MS);
  }
}

function releaseLock(lockFile) {
  try {
    const ownerPid = Number.parseInt(fs.readFileSync(lockFile, "utf8"), 10);
    if (ownerPid === process.pid) {
      fs.unlinkSync(lockFile);
    }
  } catch {
    // Ignore a lock that was already broken or removed.
  }
}

/**
 * Run `fn` while holding the per-workspace state lock. The lock serializes
 * read-modify-write cycles on state.json and job files across every Claude
 * session, background worker, and hook that shares this workspace.
 */
export function withStateLock(cwd, fn) {
  ensureStateDir(cwd);
  const lockFile = path.join(resolveStateDir(cwd), STATE_LOCK_FILE_NAME);
  const depth = heldLocks.get(lockFile) ?? 0;
  if (depth === 0) {
    acquireLock(lockFile);
  }
  heldLocks.set(lockFile, depth + 1);
  try {
    return fn();
  } finally {
    const nextDepth = (heldLocks.get(lockFile) ?? 1) - 1;
    if (nextDepth <= 0) {
      heldLocks.delete(lockFile);
      releaseLock(lockFile);
    } else {
      heldLocks.set(lockFile, nextDepth);
    }
  }
}

function writeFileAtomic(filePath, contents) {
  const tempFile = `${filePath}.${process.pid}.${Math.random().toString(36).slice(2, 8)}.tmp`;
  try {
    fs.writeFileSync(tempFile, contents, "utf8");
    fs.renameSync(tempFile, filePath);
  } catch (error) {
    try {
      fs.unlinkSync(tempFile);
    } catch {
      // Ignore cleanup failures for the temp file.
    }
    throw error;
  }
}

export function loadState(cwd) {
  const stateFile = resolveStateFile(cwd);
  if (!fs.existsSync(stateFile)) {
    return defaultState();
  }

  try {
    const parsed = JSON.parse(fs.readFileSync(stateFile, "utf8"));
    return {
      ...defaultState(),
      ...parsed,
      config: {
        ...defaultState().config,
        ...(parsed.config ?? {})
      },
      jobs: Array.isArray(parsed.jobs) ? parsed.jobs : []
    };
  } catch {
    return defaultState();
  }
}

function pruneJobs(jobs) {
  return [...jobs]
    .sort((left, right) => String(right.updatedAt ?? "").localeCompare(String(left.updatedAt ?? "")))
    .slice(0, MAX_JOBS);
}

function removeFileIfExists(filePath) {
  if (!filePath) {
    return;
  }
  try {
    fs.unlinkSync(filePath);
  } catch (error) {
    if (error?.code !== "ENOENT") {
      throw error;
    }
  }
}

export function saveState(cwd, state) {
  return withStateLock(cwd, () => saveStateLocked(cwd, state));
}

function saveStateLocked(cwd, state) {
  const previousJobs = loadState(cwd).jobs;
  ensureStateDir(cwd);
  const nextJobs = pruneJobs(state.jobs ?? []);
  const nextState = {
    version: STATE_VERSION,
    config: {
      ...defaultState().config,
      ...(state.config ?? {})
    },
    jobs: nextJobs
  };

  const retainedIds = new Set(nextJobs.map((job) => job.id));
  for (const job of previousJobs) {
    if (retainedIds.has(job.id)) {
      continue;
    }
    removeJobFile(resolveJobFile(cwd, job.id));
    removeFileIfExists(job.logFile);
  }

  writeFileAtomic(resolveStateFile(cwd), `${JSON.stringify(nextState, null, 2)}\n`);
  return nextState;
}

export function updateState(cwd, mutate) {
  return withStateLock(cwd, () => {
    const state = loadState(cwd);
    mutate(state);
    return saveStateLocked(cwd, state);
  });
}

export function generateJobId(prefix = "job") {
  const random = Math.random().toString(36).slice(2, 8);
  return `${prefix}-${Date.now().toString(36)}-${random}`;
}

export function upsertJob(cwd, jobPatch) {
  return updateState(cwd, (state) => {
    const timestamp = nowIso();
    const existingIndex = state.jobs.findIndex((job) => job.id === jobPatch.id);
    if (existingIndex === -1) {
      state.jobs.unshift({
        createdAt: timestamp,
        updatedAt: timestamp,
        ...jobPatch
      });
      return;
    }
    state.jobs[existingIndex] = {
      ...state.jobs[existingIndex],
      ...jobPatch,
      updatedAt: timestamp
    };
  });
}

export function listJobs(cwd) {
  return loadState(cwd).jobs;
}

export function setConfig(cwd, key, value) {
  return updateState(cwd, (state) => {
    state.config = {
      ...state.config,
      [key]: value
    };
  });
}

export function getConfig(cwd) {
  return loadState(cwd).config;
}

export function writeJobFile(cwd, jobId, payload) {
  ensureStateDir(cwd);
  const jobFile = resolveJobFile(cwd, jobId);
  writeFileAtomic(jobFile, `${JSON.stringify(payload, null, 2)}\n`);
  return jobFile;
}

export function readJobFile(jobFile) {
  return JSON.parse(fs.readFileSync(jobFile, "utf8"));
}

function removeJobFile(jobFile) {
  removeFileIfExists(jobFile);
}

export function resolveJobLogFile(cwd, jobId) {
  ensureStateDir(cwd);
  return path.join(resolveJobsDir(cwd), `${jobId}.log`);
}

export function resolveJobFile(cwd, jobId) {
  ensureStateDir(cwd);
  return path.join(resolveJobsDir(cwd), `${jobId}.json`);
}

/**
 * Find the workspace that owns `jobId` when it is not tracked in the
 * workspace resolved from `cwd`. Each git worktree gets its own state
 * directory, so a job started from the main checkout is otherwise invisible
 * from a sibling worktree (and vice versa). Only exact job ids are matched.
 */
export function findJobWorkspace(cwd, jobId) {
  if (typeof jobId !== "string" || !/^[A-Za-z0-9._-]+$/.test(jobId)) {
    return null;
  }

  const ownStateDir = resolveStateDir(cwd);
  const stateRoot = path.dirname(ownStateDir);
  let entries;
  try {
    entries = fs.readdirSync(stateRoot);
  } catch {
    return null;
  }

  for (const entry of entries) {
    const stateDir = path.join(stateRoot, entry);
    if (stateDir === ownStateDir) {
      continue;
    }
    const jobFile = path.join(stateDir, JOBS_DIR_NAME, `${jobId}.json`);
    if (!fs.existsSync(jobFile)) {
      continue;
    }
    try {
      const workspaceRoot = readJobFile(jobFile).workspaceRoot;
      if (typeof workspaceRoot === "string" && workspaceRoot && resolveStateDir(workspaceRoot) === stateDir) {
        return workspaceRoot;
      }
    } catch {
      // Ignore unreadable job files and keep searching.
    }
  }
  return null;
}
