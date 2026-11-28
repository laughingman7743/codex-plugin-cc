import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import { buildEnv, installFakeCodex } from "./fake-codex-fixture.mjs";
import { initGitRepo, makeTempDir, run } from "./helpers.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PLUGIN_ROOT = path.join(ROOT, "plugins", "codex");
const SCRIPT = path.join(PLUGIN_ROOT, "scripts", "codex-companion.mjs");
const SESSION_HOOK = path.join(PLUGIN_ROOT, "scripts", "session-lifecycle-hook.mjs");
const STATE_MODULE = path.join(PLUGIN_ROOT, "scripts", "lib", "state.mjs");

async function waitFor(predicate, { timeoutMs = 10000, intervalMs = 50 } = {}) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const value = await predicate();
    if (value) {
      return value;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error("Timed out waiting for condition.");
}

function isAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error?.code === "EPERM";
  }
}

function killGroup(pid, signal = "SIGTERM") {
  if (!Number.isFinite(pid)) {
    return;
  }
  try {
    process.kill(-pid, signal);
  } catch {
    try {
      process.kill(pid, signal);
    } catch {
      // Ignore processes that already exited.
    }
  }
}

function setupWorkspace(behavior = "review-ok") {
  const repo = makeTempDir();
  const binDir = makeTempDir();
  const dataDir = makeTempDir();
  installFakeCodex(binDir, behavior);
  initGitRepo(repo);
  fs.writeFileSync(path.join(repo, "README.md"), "hello\n");
  run("git", ["add", "README.md"], { cwd: repo });
  run("git", ["commit", "-m", "init"], { cwd: repo });
  const env = { ...buildEnv(binDir), CLAUDE_PLUGIN_DATA: dataDir };
  return { repo, binDir, dataDir, env };
}

function stateDirs(dataDir) {
  const root = path.join(dataDir, "state");
  return fs.existsSync(root) ? fs.readdirSync(root).map((entry) => path.join(root, entry)) : [];
}

function soleStateDir(dataDir) {
  const dirs = stateDirs(dataDir);
  assert.equal(dirs.length, 1, `expected one state dir, found ${dirs.join(", ")}`);
  return dirs[0];
}

function readJob(stateDir, jobId) {
  const state = JSON.parse(fs.readFileSync(path.join(stateDir, "state.json"), "utf8"));
  return state.jobs.find((job) => job.id === jobId) ?? null;
}

function readBrokerState(stateDir, sessionId) {
  const file = path.join(stateDir, `broker-${sessionId}.json`);
  return fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, "utf8")) : null;
}

function endSession(repo, env, sessionId) {
  return run("node", [SESSION_HOOK, "SessionEnd"], {
    cwd: repo,
    env: { ...env, CODEX_COMPANION_SESSION_ID: sessionId },
    input: JSON.stringify({ hook_event_name: "SessionEnd", session_id: sessionId, cwd: repo })
  });
}

async function launchStreamingJob(repo, env, prompt) {
  const launched = run("node", [SCRIPT, "task", "--background", "--json", prompt], { cwd: repo, env });
  assert.equal(launched.status, 0, launched.stderr);
  const { jobId } = JSON.parse(launched.stdout);
  return jobId;
}

test("another session's SessionEnd does not stop an in-flight job or its broker", async (t) => {
  const { repo, dataDir, env } = setupWorkspace("interruptible-slow-task");
  const envA = { ...env, CODEX_COMPANION_SESSION_ID: "sess-A" };
  const jobId = await launchStreamingJob(repo, envA, "long running investigation");
  const stateDir = soleStateDir(dataDir);

  const running = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job?.status === "running" && job.turnId ? job : null;
  });
  const broker = readBrokerState(stateDir, "sess-A");
  assert.ok(broker, "session A should own a session-scoped broker");
  assert.equal(fs.existsSync(path.join(stateDir, "broker.json")), false);
  t.after(() => killGroup(broker.pid));

  const hook = endSession(repo, env, "sess-B");
  assert.equal(hook.status, 0, hook.stderr);
  assert.equal(isAlive(broker.pid), true, "session B must not shut down session A's broker");
  assert.equal(isAlive(running.pid), true, "session B must not kill session A's worker");

  const finished = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job && job.status !== "running" && job.status !== "queued" ? job : null;
  }, { timeoutMs: 15000 });
  assert.equal(finished.status, "completed");

  const hookA = endSession(repo, env, "sess-A");
  assert.equal(hookA.status, 0, hookA.stderr);
  assert.equal(readBrokerState(stateDir, "sess-A"), null);
  await waitFor(() => !isAlive(broker.pid));
});

test("a job is recorded as failed when its broker dies mid-turn", async (t) => {
  const { repo, dataDir, env } = setupWorkspace("interruptible-slow-task");
  const envA = { ...env, CODEX_COMPANION_SESSION_ID: "sess-crash" };
  const jobId = await launchStreamingJob(repo, envA, "work that loses its broker");
  const stateDir = soleStateDir(dataDir);

  const running = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job?.status === "running" && job.turnId ? job : null;
  });
  const broker = readBrokerState(stateDir, "sess-crash");
  assert.ok(broker);
  t.after(() => killGroup(broker.pid, "SIGKILL"));

  killGroup(broker.pid, "SIGKILL");

  const failed = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job?.status === "failed" ? job : null;
  });
  assert.match(failed.errorMessage, /closed before the turn completed/);
  assert.equal(failed.pid, null);
  assert.ok(failed.completedAt);
  await waitFor(() => !isAlive(running.pid));

  const stored = JSON.parse(fs.readFileSync(path.join(stateDir, "jobs", `${jobId}.json`), "utf8"));
  assert.equal(stored.status, "failed");
});

test("a foreground task exits non-zero when its broker dies mid-turn", async (t) => {
  const { repo, dataDir, env } = setupWorkspace("interruptible-slow-task");
  const envA = { ...env, CODEX_COMPANION_SESSION_ID: "sess-fg" };
  const child = spawn(process.execPath, [SCRIPT, "task", "--json", "foreground work"], {
    cwd: repo,
    env: envA,
    stdio: ["ignore", "pipe", "pipe"]
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => (stderr += chunk));
  const exited = new Promise((resolve) => child.on("exit", (code) => resolve(code)));

  const stateDir = await waitFor(() => stateDirs(dataDir)[0] ?? null);
  const broker = await waitFor(() => {
    const state = fs.existsSync(path.join(stateDir, "state.json"))
      ? JSON.parse(fs.readFileSync(path.join(stateDir, "state.json"), "utf8"))
      : null;
    return state?.jobs[0]?.turnId ? readBrokerState(stateDir, "sess-fg") : null;
  });
  t.after(() => killGroup(broker.pid, "SIGKILL"));

  killGroup(broker.pid, "SIGKILL");
  const code = await exited;
  assert.notEqual(code, 0);
  assert.match(stderr, /closed before the turn completed/);
});

test("a detached worker records a failure when it is terminated", async (t) => {
  const { repo, dataDir, env } = setupWorkspace("interruptible-slow-task");
  const envA = { ...env, CODEX_COMPANION_SESSION_ID: "sess-term" };
  const jobId = await launchStreamingJob(repo, envA, "work that gets terminated");
  const stateDir = soleStateDir(dataDir);
  const running = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job?.status === "running" && job.turnId ? job : null;
  });
  t.after(() => {
    const broker = readBrokerState(stateDir, "sess-term");
    killGroup(broker?.pid);
  });

  process.kill(running.pid, "SIGTERM");

  const failed = await waitFor(() => {
    const job = readJob(stateDir, jobId);
    return job?.status === "failed" ? job : null;
  });
  assert.match(failed.errorMessage, /terminated by SIGTERM/);
});

function writeRunningJob(stateDir, workspace, { id, pid }) {
  const jobsDir = path.join(stateDir, "jobs");
  fs.mkdirSync(jobsDir, { recursive: true });
  const logFile = path.join(jobsDir, `${id}.log`);
  fs.writeFileSync(logFile, "[2026-11-28T00:00:00.000Z] Starting Codex Task.\n", "utf8");
  const job = {
    id,
    kind: "task",
    jobClass: "task",
    title: "Codex Task",
    workspaceRoot: workspace,
    status: "running",
    phase: "running",
    pid,
    logFile,
    createdAt: "2026-11-28T00:00:00.000Z",
    startedAt: "2026-11-28T00:00:01.000Z",
    updatedAt: "2026-11-28T00:00:02.000Z"
  };
  fs.writeFileSync(path.join(jobsDir, `${id}.json`), JSON.stringify(job, null, 2), "utf8");
  fs.writeFileSync(
    path.join(stateDir, "state.json"),
    `${JSON.stringify({ version: 1, config: { stopReviewGate: false }, jobs: [job] }, null, 2)}\n`,
    "utf8"
  );
}

async function resolveStateDirFor(workspace, dataDir) {
  const { resolveStateDir } = await import(STATE_MODULE);
  const previous = process.env.CLAUDE_PLUGIN_DATA;
  process.env.CLAUDE_PLUGIN_DATA = dataDir;
  try {
    return resolveStateDir(workspace);
  } finally {
    if (previous === undefined) {
      delete process.env.CLAUDE_PLUGIN_DATA;
    } else {
      process.env.CLAUDE_PLUGIN_DATA = previous;
    }
  }
}

test("status marks a running job whose worker process is gone as failed", async () => {
  const workspace = makeTempDir();
  const dataDir = makeTempDir();
  const stateDir = await resolveStateDirFor(workspace, dataDir);
  const deadPid = spawnSync(process.execPath, ["-e", ""]).pid;
  writeRunningJob(stateDir, workspace, { id: "task-orphan", pid: deadPid });
  const env = { ...process.env, CLAUDE_PLUGIN_DATA: dataDir };

  const status = run("node", [SCRIPT, "status", "task-orphan", "--wait", "--timeout-ms", "3000", "--json"], {
    cwd: workspace,
    env
  });
  assert.equal(status.status, 0, status.stderr);
  const payload = JSON.parse(status.stdout);
  assert.equal(payload.job.status, "failed");
  assert.match(payload.job.errorMessage, new RegExp(`process ${deadPid} exited without recording a result`));

  const stored = JSON.parse(fs.readFileSync(path.join(stateDir, "jobs", "task-orphan.json"), "utf8"));
  assert.equal(stored.status, "failed");

  const result = run("node", [SCRIPT, "result", "task-orphan", "--json"], { cwd: workspace, env });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(JSON.parse(result.stdout).job.status, "failed");
});

test("status keeps a running job whose worker process is still alive", async (t) => {
  const workspace = makeTempDir();
  const dataDir = makeTempDir();
  const stateDir = await resolveStateDirFor(workspace, dataDir);
  const worker = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", "codex-companion.mjs", "task-worker"], {
    detached: true,
    stdio: "ignore"
  });
  worker.unref();
  t.after(() => killGroup(worker.pid));
  writeRunningJob(stateDir, workspace, { id: "task-alive", pid: worker.pid });

  const status = run("node", [SCRIPT, "status", "task-alive", "--json"], {
    cwd: workspace,
    env: { ...process.env, CLAUDE_PLUGIN_DATA: dataDir }
  });
  assert.equal(status.status, 0, status.stderr);
  assert.equal(JSON.parse(status.stdout).job.status, "running");
});

test("status and result resolve a job id started from a sibling git worktree", () => {
  const { repo, dataDir, env } = setupWorkspace();
  const worktree = path.join(makeTempDir(), "wt");
  const added = run("git", ["worktree", "add", "-b", "feature", worktree], { cwd: repo });
  assert.equal(added.status, 0, added.stderr);

  const task = run("node", [SCRIPT, "task", "--json", "quick task in the main checkout"], { cwd: repo, env });
  assert.equal(task.status, 0, task.stderr);
  const mainStateDir = soleStateDir(dataDir);
  const state = JSON.parse(fs.readFileSync(path.join(mainStateDir, "state.json"), "utf8"));
  const jobId = state.jobs[0].id;

  const status = run("node", [SCRIPT, "status", jobId, "--json"], { cwd: worktree, env });
  assert.equal(status.status, 0, status.stderr);
  const statusPayload = JSON.parse(status.stdout);
  assert.equal(statusPayload.job.id, jobId);
  assert.equal(fs.realpathSync(statusPayload.workspaceRoot), fs.realpathSync(repo));

  const result = run("node", [SCRIPT, "result", jobId, "--json"], { cwd: worktree, env });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(JSON.parse(result.stdout).job.status, "completed");

  const unknown = run("node", [SCRIPT, "status", "task-does-not-exist", "--json"], { cwd: worktree, env });
  assert.notEqual(unknown.status, 0);
  assert.match(unknown.stderr, /No job found/);
});

test("concurrent state updates from several processes do not lose jobs", async () => {
  const workspace = makeTempDir();
  const dataDir = makeTempDir();
  const writers = 8;
  const perWriter = 5;
  const source = `
    import { upsertJob, writeJobFile } from ${JSON.stringify(STATE_MODULE)};
    const workspace = ${JSON.stringify(workspace)};
    for (let i = 0; i < ${perWriter}; i++) {
      const id = "job-" + process.argv[1] + "-" + i;
      writeJobFile(workspace, id, { id });
      upsertJob(workspace, { id, status: "running" });
    }
  `;
  const exits = await Promise.all(
    Array.from({ length: writers }, (_, index) =>
      new Promise((resolve) => {
        const child = spawn(process.execPath, ["--input-type=module", "-e", source, String(index)], {
          env: { ...process.env, CLAUDE_PLUGIN_DATA: dataDir },
          stdio: ["ignore", "ignore", "inherit"]
        });
        child.on("exit", resolve);
      })
    )
  );
  assert.deepEqual(exits, Array(writers).fill(0));

  const stateDir = soleStateDir(dataDir);
  const jobs = JSON.parse(fs.readFileSync(path.join(stateDir, "state.json"), "utf8")).jobs;
  assert.equal(jobs.length, writers * perWriter);
  const jobFiles = fs.readdirSync(path.join(stateDir, "jobs")).filter((file) => file.endsWith(".json"));
  assert.equal(jobFiles.length, writers * perWriter);
  assert.equal(fs.existsSync(path.join(stateDir, "state.lock")), false);
});

test("an idle broker shuts itself down and removes its state file", async (t) => {
  const { repo, dataDir, env } = setupWorkspace();
  const envIdle = {
    ...env,
    CODEX_COMPANION_SESSION_ID: "sess-idle",
    CODEX_COMPANION_BROKER_IDLE_TIMEOUT_MS: "1500"
  };
  const task = run("node", [SCRIPT, "task", "quick task"], { cwd: repo, env: envIdle });
  assert.equal(task.status, 0, task.stderr);

  const stateDir = soleStateDir(dataDir);
  const broker = readBrokerState(stateDir, "sess-idle");
  assert.ok(broker, "broker state should exist right after the task");
  t.after(() => killGroup(broker.pid));

  await waitFor(() => !isAlive(broker.pid), { timeoutMs: 10000 });
  assert.equal(readBrokerState(stateDir, "sess-idle"), null);
});
