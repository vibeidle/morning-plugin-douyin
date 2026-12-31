import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import * as server from "./server.js";
import {
  DAEMON_SERVICE_NAME,
  ENGINE_INSTALL_PS1_URL,
  ENGINE_INSTALL_SH_URL,
  MIN_ENGINE_VERSION,
  isDevEngineVersion,
  resolveAndExec,
} from "./common.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const pluginRoot = path.resolve(__dirname, "..");

const DOUYIN_ICON_PATH =
  "M19.59 6.69a4.83 4.83 0 0 1-3.77-4.25V2h-3.45v13.67a2.89 2.89 0 0 1-2.88 2.5 2.89 2.89 0 0 1-2.89-2.89 2.89 2.89 0 0 1 2.89-2.89c.28 0 .54.04.79.1V9.01a6.27 6.27 0 0 0-.79-.05 6.34 6.34 0 0 0-6.34 6.34 6.34 6.34 0 0 0 6.34 6.34 6.34 6.34 0 0 0 6.33-6.34V8.69a8.18 8.18 0 0 0 4.78 1.52V6.76a4.85 4.85 0 0 1-1.01-.07Z";

const EXPECTED_ICON_OBJ = {
  viewBox: "0 0 24 24",
  mode: "fill",
  path: DOUYIN_ICON_PATH,
};

const EXPECTED_HANDLERS = [
  "status",
  "daemon-control",
  "engine-install",
  "engine-update",
  "account-add",
  "account-update",
  "account-control",
  "storage-stats",
  "storage-clean",
];

const SYNTHETIC_SESSION_ID = "synth_sessionid_9f8e7d6c5b4a3210";
const SYNTHETIC_SID_GUARD = "synth_sid_guard_ab12cd34ef56%7C1798316529%7C5184000";
const SYNTHETIC_TTWID = "synth_ttwid_xyz987654";
const SYNTHETIC_CURL = `curl 'https://localhost/aweme/v1/web/user/profile/self/' -H 'cookie: sessionid=${SYNTHETIC_SESSION_ID}; sid_guard=${SYNTHETIC_SID_GUARD}; ttwid=${SYNTHETIC_TTWID}'`;
const SYNTHETIC_COOKIE_JSON = JSON.stringify([
  { name: "sessionid", value: SYNTHETIC_SESSION_ID },
  { name: "sid_guard", value: SYNTHETIC_SID_GUARD },
  { name: "ttwid", value: SYNTHETIC_TTWID },
]);

function readText(relPath) {
  return fs.readFileSync(path.join(pluginRoot, relPath), "utf8");
}

function loadManifest() {
  return JSON.parse(readText("plugin.json"));
}

function assertStrictMoeJSON(value, jsonPath = "$") {
  if (value === null) return;
  const t = typeof value;
  if (t === "undefined") {
    assert.fail(`moejs strict JSON violation: ${jsonPath} is undefined`);
  }
  if (t === "number") {
    assert.ok(
      Number.isFinite(value),
      `moejs strict JSON violation: ${jsonPath} is non-finite (${value})`,
    );
    return;
  }
  if (t === "string" || t === "boolean") return;
  if (t !== "object") {
    assert.fail(`moejs strict JSON violation: ${jsonPath} has unsupported type ${t}`);
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      assertStrictMoeJSON(value[i], `${jsonPath}[${i}]`);
    }
    return;
  }
  for (const [key, val] of Object.entries(value)) {
    assertStrictMoeJSON(val, `${jsonPath}.${key}`);
  }
}

function scanAuditRecords(auditRecords, secrets) {
  const hits = [];
  for (const rec of auditRecords) {
    for (const field of ["input", "output", "error"]) {
      const text = typeof rec[field] === "string" ? rec[field] : "";
      if (!text) continue;
      for (const secret of secrets) {
        if (secret && text.includes(secret)) {
          hits.push({ name: rec.name, field, secret });
        }
      }
    }
  }
  return hits;
}

function assertNoSecretLeak(run, secrets, { allowLeakyExecWait = false, context = "" } = {}) {
  const prefix = context ? `${context}: ` : "";
  const resultDump = JSON.stringify(run.result);
  const logDump = run.logs.join("\n");
  for (const secret of secrets) {
    assert.equal(resultDump.includes(secret), false, `${prefix}handler return leaked secret`);
    assert.equal(logDump.includes(secret), false, `${prefix}logs leaked secret`);
  }
  const hits = scanAuditRecords(run.auditRecords, secrets);
  if (!allowLeakyExecWait) {
    assert.deepEqual(hits, [], `${prefix}expected 0 audit hits across all records`);
    return;
  }
  const nonExecWaitHits = hits.filter(
    h => !(h.name === "exec.wait" && h.field === "output"),
  );
  assert.deepEqual(nonExecWaitHits, [], `${prefix}non-exec.wait records must have 0 secret hits`);
  const execWaitHits = hits.filter(
    h => h.name === "exec.wait" && h.field === "output",
  );
  assert.ok(
    execWaitHits.length > 0,
    `${prefix}counterexample check: leaky CLI output must be detected in exec.wait`,
  );
}

function createMorningMock({
  os: osName = "darwin",
  arch = "arm64",
  homeDir = "/Users/tester",
  services = [],
  execHandler,
} = {}) {
  const execCalls = [];
  const serviceOps = [];
  const viewPosts = [];
  const auditRecords = [];
  const morningLogs = [];
  const jobs = new Map();
  let nextJobId = 1;
  let currentServices = services.map(s => ({ ...s }));

  const mock = {
    context: {
      config: {},
      os: osName,
      arch,
      homeDir,
    },
    log(message, data) {
      const encoded = JSON.stringify(
        data === undefined ? { message } : { message, data },
      );
      morningLogs.push(encoded);
      auditRecords.push({ name: "log", input: encoded, output: "null", error: "" });
    },
    views: {
      post(name, payload) {
        viewPosts.push({ name, payload });
        auditRecords.push({
          name: "views.post",
          input: JSON.stringify({ event: name, payload }),
          output: "null",
          error: "",
        });
      },
    },
    exec: {
      start(req) {
        execCalls.push(req);
        const jobID = `job_${nextJobId++}`;
        const auditedStartInput = {
          ...req,
          ...(req.redactStdin && req.stdin !== undefined ? { stdin: "[REDACTED]" } : {}),
        };
        auditRecords.push({
          name: "exec.start",
          input: JSON.stringify(auditedStartInput),
          output: JSON.stringify({ jobID }),
          error: "",
        });
        const result = execHandler(req, execCalls.length - 1);
        jobs.set(jobID, result);
        return { jobID };
      },
      wait(waitReq) {
        const res = jobs.get(waitReq.jobID);
        if (!res) throw new Error(`Unknown jobID: ${waitReq.jobID}`);
        auditRecords.push({
          name: "exec.wait",
          input: JSON.stringify(waitReq),
          output: JSON.stringify(res),
          error: "",
        });
        return res;
      },
      listServices() {
        return currentServices.map(s => ({ ...s }));
      },
      startService({ name, argv }) {
        serviceOps.push({ op: "start", name, argv });
        const svc = {
          package: "douyin",
          name,
          argv,
          desiredState: "running",
          phase: "running",
          restartCount: 0,
          startedAt: "2026-12-27T12:00:00Z",
          updatedAt: "2026-12-27T12:00:00Z",
        };
        currentServices = currentServices.filter(s => s.name !== name);
        currentServices.push(svc);
        return svc;
      },
      stopService({ name }) {
        serviceOps.push({ op: "stop", name });
        const existing = currentServices.find(s => s.name === name);
        const svc = {
          package: "douyin",
          name,
          argv: existing?.argv || [],
          desiredState: "stopped",
          phase: "stopped",
          restartCount: existing?.restartCount || 0,
          updatedAt: "2026-12-27T12:01:00Z",
        };
        currentServices = currentServices.filter(s => s.name !== name);
        currentServices.push(svc);
        return svc;
      },
    },
  };

  return { mock, execCalls, serviceOps, viewPosts, auditRecords, morningLogs };
}

async function withMorning(harness, fn, { handlerName = "", handlerInput } = {}) {
  const prev = globalThis.morning;
  const logs = [];
  const origLog = console.log;
  const origWarn = console.warn;
  const origError = console.error;
  const capture =
    level =>
    (...args) => {
      const line = args
        .map(a => (typeof a === "string" ? a : JSON.stringify(a)))
        .join(" ");
      logs.push(line);
      harness.auditRecords.push({
        name: `console.${level}`,
        input: line,
        output: "",
        error: "",
      });
    };
  console.log = capture("log");
  console.warn = capture("warn");
  console.error = capture("error");
  globalThis.morning = harness.mock;
  try {
    const result = await fn();
    if (handlerName) {
      const manifest = loadManifest();
      const handlerMeta = manifest.ui?.server?.handlers?.[handlerName] ?? {};
      harness.auditRecords.push({
        name: `ui.server.${handlerName}`,
        input: handlerMeta.redactInput ? "[REDACTED]" : JSON.stringify(handlerInput ?? {}),
        output: JSON.stringify(result),
        error: "",
      });
    }
    return {
      result,
      logs: [...logs, ...harness.morningLogs],
      auditRecords: harness.auditRecords,
    };
  } finally {
    globalThis.morning = prev;
    console.log = origLog;
    console.warn = origWarn;
    console.error = origError;
  }
}

function ctlArgsFromReq(req) {
  assert.equal(req.argv.includes("--data-dir"), false, "plugin must NEVER pass --data-dir");
  if (req.argv[0] === "/bin/sh") {
    assert.equal(req.argv[3], "douyin-engine");
    assert.equal(req.argv[4], "ctl");
    return req.argv.slice(5);
  }
  assert.equal(req.argv[1], "ctl");
  return req.argv.slice(2);
}

test("plugin.json satisfies v3 Telegram-parity contract (9 kebab-case handlers, bilingual titles, Douyin SVG icon, no doctor/proxy)", () => {
  const manifest = loadManifest();
  assert.equal(manifest.name, "douyin");
  assert.equal(manifest.version, "0.0.1");
  assert.deepEqual(manifest.engines, { morning: ">=0.0.4" });
  assert.equal(manifest.title, "Douyin");
  assert.deepEqual(manifest.titles, { en: "Douyin", "zh-Hans": "抖音" });
  assert.equal(typeof manifest.description, "string");
  assert.equal(typeof manifest.descriptions?.en, "string");
  assert.equal(typeof manifest.descriptions?.["zh-Hans"], "string");
  assert.equal(manifest.homepage, "https://github.com/vibeidle/morning-plugin-douyin");
  assert.equal(manifest.repository, "https://github.com/vibeidle/morning-plugin-douyin");
  assert.equal(manifest.author, "vibeidle");
  assert.equal(manifest.license, "AGPL-3.0-or-later");
  assert.deepEqual(manifest.icon, EXPECTED_ICON_OBJ);
  assert.equal(manifest.visibility, "admin");
  assert.deepEqual(manifest.permissions, ["exec"]);
  assert.deepEqual(manifest.docs, ["README.md"]);
  assert.equal("configSchema" in manifest, false);

  assert.equal(fs.existsSync(path.join(pluginRoot, "README.md")), true);
  assert.equal(fs.existsSync(path.join(pluginRoot, "README.zh-CN.md")), true);
  assert.equal(fs.existsSync(path.join(pluginRoot, "CHANGELOG.md")), true);

  assert.equal(manifest.ui.pages.length, 1);
  assert.deepEqual(manifest.ui.pages[0], {
    id: "main",
    entry: "view/index.html",
    assets: ["view/app.js", "view/style.css"],
    title: "Douyin",
    titles: { en: "Douyin", "zh-Hans": "抖音" },
    icon: EXPECTED_ICON_OBJ,
    keepAlive: true,
  });

  assert.equal("actions" in manifest.ui, false, "deprecated channel.header ui.actions must not be declared");
  assert.equal(manifest.ui.actions, undefined);

  const handlers = manifest.ui.server.handlers;
  assert.deepEqual(Object.keys(handlers).sort(), [...EXPECTED_HANDLERS].sort());
  assert.equal(Object.keys(handlers).length, 9);
  for (const name of EXPECTED_HANDLERS) {
    assert.equal(handlers[name].readOnly, false, `handler ${name} must declare readOnly: false`);
    assert.equal(/proxy/i.test(name), false, `must not expose proxy handler: ${name}`);
    assert.equal(/doctor/i.test(name), false, `must not expose doctor handler: ${name}`);
    assert.equal(
      /[\u4e00-\u9fff]/.test(handlers[name].description || ""),
      false,
      `handler ${name} description must be clean English`,
    );
  }
  assert.equal(handlers["account-add"].redactInput, true, "account-add must declare redactInput: true");
  assert.equal(handlers["account-update"].redactInput, true, "account-update must declare redactInput: true");

  // User-facing plugin docs must use lowercase morning and avoid internal jargon
  for (const docFile of ["README.md", "README.zh-CN.md", "CHANGELOG.md"]) {
    const content = readText(docFile);
    assert.equal(/\bMorning\b/.test(content), false, `${docFile} must use lowercase morning`);
    assert.equal(content.includes("抖音私信"), false, `${docFile} must not contain 抖音私信`);
  }
});

test("functions/server.js exports exact 9 kebab-case handlers explicitly and constants align with v3 contract", () => {
  assert.equal(DAEMON_SERVICE_NAME, "daemon");
  assert.equal(MIN_ENGINE_VERSION, "0.0.1");
  assert.equal(
    ENGINE_INSTALL_SH_URL,
    "https://raw.githubusercontent.com/vibeidle/morning-plugin-douyin/main/scripts/install.sh",
  );
  assert.equal(
    ENGINE_INSTALL_PS1_URL,
    "https://raw.githubusercontent.com/vibeidle/morning-plugin-douyin/main/scripts/install.ps1",
  );
  assert.ok(resolveAndExec.includes("douyin-engine"));

  assert.equal(isDevEngineVersion("0.0.0-dev"), true);
  assert.equal(isDevEngineVersion("v0.0.0-dev"), true);
  assert.equal(isDevEngineVersion("0.0.0-dev.123"), true);
  assert.equal(isDevEngineVersion("0.0.1"), false);
  assert.equal(isDevEngineVersion("0.0.0"), false);

  const src = readText("functions/server.js");
  assert.equal(/\bexport\s*\*/.test(src), false);
  assert.equal(/\bexport\s+default\b/.test(src), false);

  assert.equal("default" in server, false);
  assert.deepEqual(Object.keys(server).sort(), [...EXPECTED_HANDLERS].sort());
  for (const name of EXPECTED_HANDLERS) {
    assert.equal(typeof server[name], "function", `missing export ${name}`);
  }
});

test("status reads version directly from ctl status --json without spawning version --json, recognizes 0.0.0-dev, and falls back only on failure", async () => {
  const status = server.status;

  // 1. Not installed -> single ctl status call returns exitCode 127, no extra version exec
  const hNotInstalled = createMorningMock({
    execHandler: () => ({ status: "exited", exitCode: 127, stdout: "", stderr: "" }),
  });
  const r1 = await withMorning(hNotInstalled, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(r1.result);
  assert.equal(r1.result.ok, true);
  assert.equal(r1.result.installed, false);
  assert.equal(r1.result.code, "not_installed");
  assert.equal(r1.result.minEngineVersion, "0.0.1");
  assert.equal(hNotInstalled.execCalls.length, 1, "not_installed must only execute 1 command");

  // 2. Normal running status -> ONLY 1 exec call (`ctl status --json`), NO separate `version --json`!
  const hRunning = createMorningMock({
    services: [
      {
        package: "douyin",
        name: "daemon",
        argv: ["/bin/sh", "-c", "...", "douyin-engine", "daemon"],
        desiredState: "running",
        phase: "running",
        restartCount: 1,
        startedAt: "2026-12-27T12:00:00Z",
        updatedAt: "2026-12-27T12:00:00Z",
      },
    ],
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), ["status", "--json"]);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({
          ok: true,
          version: "0.0.1",
          dataDir: "/tmp/synthetic-morning/data/plugins/douyin",
          controlSock: "/tmp/synthetic-morning/data/plugins/douyin/control.sock",
          serviceRunning: true,
          controlSocketReachable: true,
          proxySummary: "system (direct)",
          totalAccounts: 2,
          onlineAccounts: 1,
          totalConversations: 32,
          totalMessages: 850,
          totalMediaCacheBytes: 12288,
          accounts: [
            {
              id: "dy_1001",
              uid: "1001",
              nickname: "主账号",
              label: "工作号",
              displayName: "工作号",
              enabled: true,
              running: true,
              online: true,
              channelId: "ch_1",
              authState: "ready",
              remainingDays: 28.5,
              dbStats: { sizeBytes: 102400, conversations: 20, messages: 500, mediaCacheBytes: 8192 },
            },
            {
              id: "dy_2002",
              uid: "2002",
              nickname: "备用号",
              label: "",
              displayName: "备用号",
              enabled: false,
              running: false,
              online: false,
              authState: "auth_expired",
              remainingDays: 0,
              dbStats: { sizeBytes: 51200, conversations: 12, messages: 350, mediaCacheBytes: 4096 },
            },
          ],
        }),
        stderr: "",
      };
    },
  });
  const r2 = await withMorning(hRunning, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(r2.result);
  assert.equal(hRunning.execCalls.length, 1, "status() must NOT spawn extra version --json process on normal refresh");
  assert.equal(r2.result.installed, true);
  assert.equal(r2.result.version, "0.0.1");
  assert.equal(r2.result.engineVersion, "0.0.1");
  assert.equal(r2.result.engineOutdated, false);
  assert.equal(r2.result.service.name, "daemon");
  assert.equal(r2.result.service.phase, "running");
  assert.equal(r2.result.accounts.length, 2);

  // 3. Local dev build `0.0.0-dev` -> NEVER sets engineOutdated: true!
  const hDev = createMorningMock({
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), ["status", "--json"]);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({
          ok: true,
          version: "0.0.0-dev",
          serviceRunning: true,
          controlSocketReachable: true,
          accounts: [],
        }),
        stderr: "",
      };
    },
  });
  const rDev = await withMorning(hDev, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(rDev.result);
  assert.equal(hDev.execCalls.length, 1);
  assert.equal(rDev.result.version, "0.0.0-dev");
  assert.equal(rDev.result.engineOutdated, false, "0.0.0-dev must never set engineOutdated: true");

  // 4. Outdated engine (0.0.0 < 0.0.1) -> sets engineOutdated: true
  const hOutdated = createMorningMock({
    execHandler: () => ({
      status: "exited",
      exitCode: 0,
      stdout: JSON.stringify({
        ok: true,
        version: "0.0.0",
        serviceRunning: false,
        controlSocketReachable: false,
        accounts: [],
      }),
      stderr: "",
    }),
  });
  const rOutdated = await withMorning(hOutdated, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(rOutdated.result);
  assert.equal(rOutdated.result.engineOutdated, true);

  // 5. Fallback: when `ctl status --json` fails (e.g. old incompatible engine), fall back to `version --json`
  const hFallback = createMorningMock({
    execHandler: req => {
      if (req.argv.includes("version")) {
        return {
          status: "exited",
          exitCode: 0,
          stdout: JSON.stringify({ version: "0.0.0" }),
          stderr: "",
        };
      }
      return {
        status: "exited",
        exitCode: 1,
        stdout: "",
        stderr: JSON.stringify({
          code: "invalid_argument",
          message: 'unknown ctl subcommand "status"',
        }),
      };
    },
  });
  const rFallback = await withMorning(hFallback, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(rFallback.result);
  assert.equal(hFallback.execCalls.length, 2, "must fall back to version --json only when ctl status fails");
  assert.equal(rFallback.result.installed, true);
  assert.equal(rFallback.result.version, "0.0.0");
  assert.equal(rFallback.result.engineVersion, "0.0.0");
  assert.equal(rFallback.result.minEngineVersion, "0.0.1");
  assert.equal(rFallback.result.engineOutdated, true);
});

test("account-add passes --label/--stdin/--json with redactStdin:true, auto-starts daemon, and leaks 0 secrets (M7)", async () => {
  const accountAdd = server["account-add"];
  const secrets = [SYNTHETIC_SESSION_ID, SYNTHETIC_SID_GUARD, SYNTHETIC_TTWID, SYNTHETIC_CURL];

  // Stopped service -> auto-starts "daemon"
  const hStopped = createMorningMock({
    services: [],
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), ["account", "add", "--label", "工作号", "--stdin", "--json"]);
      assert.equal(req.redactStdin, true, "must pass redactStdin: true");
      assert.equal(req.stdin, SYNTHETIC_CURL);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({
          ok: true,
          created: true,
          account: { id: "dy_1001", uid: "1001", label: "工作号", displayName: "工作号" },
        }),
        stderr: "",
      };
    },
  });
  const run1 = await withMorning(
    hStopped,
    () => accountAdd({ raw: SYNTHETIC_CURL, label: "工作号" }),
    { handlerName: "account-add", handlerInput: { raw: SYNTHETIC_CURL, label: "工作号" } },
  );
  assertStrictMoeJSON(run1.result);
  assert.equal(run1.result.ok, true);
  assert.equal(run1.result.created, true);
  assert.equal(run1.result.autoStarted, true);
  assert.equal(run1.result.service.name, "daemon");
  assert.equal(run1.result.service.phase, "running");
  assert.equal(hStopped.serviceOps.length, 1);
  assert.equal(hStopped.serviceOps[0].name, "daemon");
  assertNoSecretLeak(run1, secrets, { context: "account-add auto-start" });

  // Already running -> does NOT start service again, supports JSON cookie format
  const hRunning = createMorningMock({
    services: [{ package: "douyin", name: "daemon", desiredState: "running", phase: "running" }],
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), ["account", "add", "--stdin", "--json"]);
      assert.equal(req.redactStdin, true);
      assert.equal(req.stdin, SYNTHETIC_COOKIE_JSON);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({
          ok: true,
          created: false,
          account: { id: "dy_1001", uid: "1001", displayName: "主号" },
        }),
        stderr: "",
      };
    },
  });
  const run2 = await withMorning(
    hRunning,
    () => accountAdd({ raw: SYNTHETIC_COOKIE_JSON }),
    { handlerName: "account-add", handlerInput: { raw: SYNTHETIC_COOKIE_JSON } },
  );
  assertStrictMoeJSON(run2.result);
  assert.equal(run2.result.autoStarted, false);
  assert.equal(hRunning.serviceOps.length, 0);
  assertNoSecretLeak(run2, [SYNTHETIC_SESSION_ID, SYNTHETIC_SID_GUARD, SYNTHETIC_TTWID, SYNTHETIC_COOKIE_JSON], {
    context: "account-add already-running JSON",
  });

  // M7 counterexample: hostile CLI stderr echoing raw secret -> redacted everywhere else
  const hLeaky = createMorningMock({
    execHandler: () => ({
      status: "exited",
      exitCode: 1,
      stdout: "",
      stderr: `failed parsing cookie: ${SYNTHETIC_CURL}`,
    }),
  });
  const run3 = await withMorning(
    hLeaky,
    () => accountAdd({ raw: SYNTHETIC_CURL }),
    { handlerName: "account-add", handlerInput: { raw: SYNTHETIC_CURL } },
  );
  assertStrictMoeJSON(run3.result);
  assert.equal(run3.result.ok, false);
  assertNoSecretLeak(run3, secrets, {
    allowLeakyExecWait: true,
    context: "account-add hostile stderr",
  });

  // Validation checks
  const rEmpty = await withMorning(hRunning, () => accountAdd({ raw: "   " }), { handlerName: "account-add" });
  assert.equal(rEmpty.result.ok, false);
  assert.equal(rEmpty.result.code, "invalid_argument");

  const rCtrl = await withMorning(hRunning, () => accountAdd({ raw: "a=b", label: "bad\nlabel" }), {
    handlerName: "account-add",
  });
  assert.equal(rCtrl.result.ok, false);
  assert.equal(rCtrl.result.code, "invalid_argument");
});

test("account-update supports label-only, raw-only (with redactStdin), both, and leaks 0 secrets (M7)", async () => {
  const accountUpdate = server["account-update"];
  const secrets = [SYNTHETIC_SESSION_ID, SYNTHETIC_SID_GUARD, SYNTHETIC_TTWID, SYNTHETIC_CURL];

  const hLabel = createMorningMock({
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), [
        "account",
        "update",
        "--account",
        "dy_1001",
        "--label",
        "新备注",
        "--json",
      ]);
      assert.equal(req.stdin, undefined);
      assert.equal(req.redactStdin, undefined);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({ ok: true, account: { id: "dy_1001", label: "新备注" } }),
        stderr: "",
      };
    },
  });
  const r1 = await withMorning(
    hLabel,
    () => accountUpdate({ accountId: "dy_1001", label: "新备注" }),
    { handlerName: "account-update", handlerInput: { accountId: "dy_1001", label: "新备注" } },
  );
  assertStrictMoeJSON(r1.result);
  assert.equal(r1.result.ok, true);

  const hRaw = createMorningMock({
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), [
        "account",
        "update",
        "--account",
        "dy_1001",
        "--label",
        "客服号",
        "--stdin",
        "--json",
      ]);
      assert.equal(req.redactStdin, true);
      assert.equal(req.stdin, SYNTHETIC_CURL);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({ ok: true, account: { id: "dy_1001", label: "客服号", authState: "ready" } }),
        stderr: "",
      };
    },
  });
  const r2 = await withMorning(
    hRaw,
    () => accountUpdate({ accountId: "dy_1001", label: "客服号", raw: SYNTHETIC_CURL }),
    { handlerName: "account-update", handlerInput: { accountId: "dy_1001", label: "客服号", raw: SYNTHETIC_CURL } },
  );
  assertStrictMoeJSON(r2.result);
  assert.equal(r2.result.ok, true);
  assertNoSecretLeak(r2, secrets, { context: "account-update raw refresh" });

  const hLeaky = createMorningMock({
    execHandler: () => ({
      status: "exited",
      exitCode: 1,
      stdout: "",
      stderr: JSON.stringify({
        code: "account_uid_mismatch",
        message: `uid mismatch for ${SYNTHETIC_SESSION_ID}`,
        detail: `cookie: sessionid=${SYNTHETIC_SESSION_ID}; sid_guard=${SYNTHETIC_SID_GUARD}`,
      }),
    }),
  });
  const r3 = await withMorning(
    hLeaky,
    () => accountUpdate({ accountId: "dy_1001", raw: SYNTHETIC_CURL }),
    { handlerName: "account-update", handlerInput: { accountId: "dy_1001", raw: SYNTHETIC_CURL } },
  );
  assertStrictMoeJSON(r3.result);
  assert.equal(r3.result.ok, false);
  assert.equal(r3.result.code, "account_uid_mismatch");
  assertNoSecretLeak(r3, secrets, { allowLeakyExecWait: true, context: "account-update hostile error" });

  const rBadId = await withMorning(hLabel, () => accountUpdate({ accountId: "--evil", label: "x" }), {
    handlerName: "account-update",
  });
  assert.equal(rBadId.result.ok, false);
  assert.equal(rBadId.result.code, "invalid_argument");

  const rEmpty = await withMorning(hLabel, () => accountUpdate({ accountId: "dy_1001" }), {
    handlerName: "account-update",
  });
  assert.equal(rEmpty.result.ok, false);
  assert.equal(rEmpty.result.code, "invalid_argument");
});

test("account-control handles all 6 actions + purge and M8 sync results[] inspection", async () => {
  const accountControl = server["account-control"];
  const seen = [];
  const h = createMorningMock({
    execHandler: req => {
      const args = ctlArgsFromReq(req);
      seen.push(args);
      if (args[1] === "sync") {
        return {
          status: "exited",
          exitCode: 0,
          stdout: JSON.stringify({
            ok: true,
            results: [{ accountId: "dy_1001", ok: true, conversationsSynced: 2, messagesInserted: 1, messagesUpdated: 0 }],
          }),
          stderr: "",
        };
      }
      return { status: "exited", exitCode: 0, stdout: JSON.stringify({ ok: true }), stderr: "" };
    },
  });

  for (const input of [
    { accountId: "dy_1001", action: "start" },
    { accountId: "dy_1001", action: "stop" },
    { accountId: "dy_1001", action: "restart" },
    { accountId: "dy_1001", action: "sync" },
    { accountId: "dy_1001", action: "clear-auth" },
    { accountId: "dy_1001", action: "remove" },
    { accountId: "dy_1001", action: "remove", purge: true },
  ]) {
    const r = await withMorning(h, () => accountControl(input), { handlerName: "account-control" });
    assertStrictMoeJSON(r.result);
    assert.equal(r.result.ok, true);
  }

  assert.deepEqual(seen, [
    ["account", "start", "--account", "dy_1001", "--json"],
    ["account", "stop", "--account", "dy_1001", "--json"],
    ["account", "restart", "--account", "dy_1001", "--json"],
    ["account", "sync", "--account", "dy_1001", "--json"],
    ["account", "clear-auth", "--account", "dy_1001", "--json"],
    ["account", "remove", "--account", "dy_1001", "--json"],
    ["account", "remove", "--account", "dy_1001", "--purge", "--json"],
  ]);

  // M8: sync result ok: false -> handler returns ok: false
  const hOffline = createMorningMock({
    execHandler: () => ({
      status: "exited",
      exitCode: 0,
      stdout: JSON.stringify({
        ok: true,
        results: [{ accountId: "dy_1001", ok: false, error: "channel_offline: account not ready" }],
      }),
      stderr: "",
    }),
  });
  const rFail = await withMorning(
    hOffline,
    () => accountControl({ accountId: "dy_1001", action: "sync" }),
    { handlerName: "account-control" },
  );
  assertStrictMoeJSON(rFail.result);
  assert.equal(rFail.result.ok, false);
  assert.equal(rFail.result.code, "sync_failed");
  assert.ok(rFail.result.error.includes("channel_offline"));
  assert.equal(hOffline.viewPosts.length, 0);

  // M8: empty results[] -> handler returns ok: false
  const hEmpty = createMorningMock({
    execHandler: () => ({
      status: "exited",
      exitCode: 0,
      stdout: JSON.stringify({ ok: true, results: [] }),
      stderr: "",
    }),
  });
  const rEmpty = await withMorning(
    hEmpty,
    () => accountControl({ accountId: "dy_1001", action: "sync" }),
    { handlerName: "account-control" },
  );
  assertStrictMoeJSON(rEmpty.result);
  assert.equal(rEmpty.result.ok, false);
  assert.equal(rEmpty.result.code, "sync_failed");
});

test("storage-stats and storage-clean invoke exact ctl subcommands and validate arguments", async () => {
  const storageStats = server["storage-stats"];
  const storageClean = server["storage-clean"];
  const seen = [];
  const h = createMorningMock({
    execHandler: req => {
      seen.push(ctlArgsFromReq(req));
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({ ok: true, filesRemoved: 3, bytesFreed: 4096 }),
        stderr: "",
      };
    },
  });

  for (const [fn, arg, name] of [
    [storageStats, {}, "storage-stats"],
    [storageStats, { accountId: "dy_1001" }, "storage-stats"],
    [storageClean, { target: "media" }, "storage-clean"],
    [storageClean, { target: "media", accountId: "dy_1001" }, "storage-clean"],
  ]) {
    const r = await withMorning(h, () => fn(arg), { handlerName: name });
    assertStrictMoeJSON(r.result);
    assert.equal(r.result.ok, true);
  }

  assert.deepEqual(seen, [
    ["storage", "stats", "--json"],
    ["storage", "stats", "--account", "dy_1001", "--json"],
    ["storage", "clean", "--target", "media", "--json"],
    ["storage", "clean", "--account", "dy_1001", "--target", "media", "--json"],
  ]);

  const rBadTarget = await withMorning(h, () => storageClean({ target: "db" }), {
    handlerName: "storage-clean",
  });
  assert.equal(rBadTarget.result.ok, false);
  assert.equal(rBadTarget.result.code, "invalid_argument");

  const rBadAcct = await withMorning(h, () => storageStats({ accountId: "-bad" }), {
    handlerName: "storage-stats",
  });
  assert.equal(rBadAcct.result.ok, false);
  assert.equal(rBadAcct.result.code, "invalid_argument");
});

test("daemon-control, engine-install, and engine-update enforce fail-closed stopService and daemon service name", async () => {
  const daemonControl = server["daemon-control"];
  const engineInstall = server["engine-install"];
  const engineUpdate = server["engine-update"];

  const h = createMorningMock({
    execHandler: () => ({ status: "exited", exitCode: 0, stdout: "{}", stderr: "" }),
  });

  const rStart = await withMorning(h, () => daemonControl({ action: "start" }), {
    handlerName: "daemon-control",
  });
  assertStrictMoeJSON(rStart.result);
  assert.equal(rStart.result.ok, true);
  assert.equal(rStart.result.service.name, "daemon");

  const rStop = await withMorning(h, () => daemonControl({ action: "stop" }), {
    handlerName: "daemon-control",
  });
  assertStrictMoeJSON(rStop.result);
  assert.equal(rStop.result.service.phase, "stopped");

  const rRestart = await withMorning(h, () => daemonControl({ action: "restart" }), {
    handlerName: "daemon-control",
  });
  assertStrictMoeJSON(rRestart.result);
  assert.deepEqual(
    h.serviceOps.map(x => `${x.op}:${x.name}`),
    ["start:daemon", "stop:daemon", "stop:daemon", "start:daemon"],
  );

  // engine-install --check
  const hInstall = createMorningMock({
    execHandler: req => {
      assert.equal(req.argv[0], "/bin/bash");
      assert.ok(req.argv[2].includes("morning-plugin-douyin/main/scripts/install.sh"));
      assert.ok(req.argv.includes("--json"));
      assert.ok(req.argv.includes("--check"));
      return { status: "exited", exitCode: 0, stdout: JSON.stringify({ ok: true, version: "0.0.1" }), stderr: "" };
    },
  });
  const rInst = await withMorning(hInstall, () => engineInstall({ checkOnly: true }), {
    handlerName: "engine-install",
  });
  assertStrictMoeJSON(rInst.result);
  assert.equal(rInst.result.version, "0.0.1");

  // engine-update apply while running -> stop + start "daemon"
  const hUpd = createMorningMock({
    services: [{ package: "douyin", name: "daemon", desiredState: "running", phase: "running" }],
    execHandler: req => {
      assert.deepEqual(ctlArgsFromReq(req), ["update", "apply", "--json"]);
      return {
        status: "exited",
        exitCode: 0,
        stdout: JSON.stringify({ ok: true, updated: true, previousVersion: "0.0.1", version: "0.0.2" }),
        stderr: "",
      };
    },
  });
  const rUpd = await withMorning(hUpd, () => engineUpdate({ action: "apply" }), {
    handlerName: "engine-update",
  });
  assertStrictMoeJSON(rUpd.result);
  assert.equal(rUpd.result.restarted, true);
  assert.deepEqual(
    hUpd.serviceOps.map(x => `${x.op}:${x.name}`),
    ["stop:daemon", "start:daemon"],
  );

  // Fail-closed stopService failure aborts restart on both engine-update and daemon-control
  const runningSvc = {
    package: "douyin",
    name: "daemon",
    argv: ["/bin/sh", "-c", "...", "douyin-engine", "daemon"],
    desiredState: "running",
    phase: "running",
  };
  let startCalls = 0;
  const hFail = createMorningMock({
    services: [runningSvc],
    execHandler: () => ({
      status: "exited",
      exitCode: 0,
      stdout: JSON.stringify({ ok: true, updated: true, previousVersion: "0.0.1", version: "0.0.2" }),
      stderr: "",
    }),
  });
  hFail.mock.exec.stopService = () => {
    throw new Error("WorkspaceWrite failed");
  };
  hFail.mock.exec.startService = () => {
    startCalls++;
    return runningSvc;
  };

  const rFailUpd = await withMorning(hFail, () => engineUpdate({ action: "apply" }), {
    handlerName: "engine-update",
  });
  assertStrictMoeJSON(rFailUpd.result);
  assert.equal(rFailUpd.result.restarted, false);
  assert.ok(rFailUpd.result.restartError.includes("WorkspaceWrite failed"));
  assert.equal(startCalls, 0);

  const rFailRestart = await withMorning(hFail, () => daemonControl({ action: "restart" }), {
    handlerName: "daemon-control",
  });
  assertStrictMoeJSON(rFailRestart.result);
  assert.equal(rFailRestart.result.ok, false);
  assert.ok(rFailRestart.result.error.includes("WorkspaceWrite failed"));
  assert.equal(startCalls, 0);
});

test("Windows host resolves candidate binaries directly without /bin/sh and passes -InstallDir to install.ps1", async () => {
  const engineInstall = server["engine-install"];
  const status = server.status;
  const daemonControl = server["daemon-control"];

  let installedPath = "";
  const hCustom = createMorningMock({
    os: "windows",
    homeDir: "C:/Users/Synthetic",
    execHandler: req => {
      if (req.argv[0] === "powershell.exe") {
        const psCmd = req.argv[req.argv.length - 1];
        const m = psCmd.match(/-InstallDir '([^']+)'/);
        assert.ok(m, `must pass custom -InstallDir: ${psCmd}`);
        assert.equal(m[1], "D:\\morning\\bin");
        installedPath = `${m[1]}\\douyin-engine.exe`;
        return {
          status: "exited",
          exitCode: 0,
          stdout: JSON.stringify({ ok: true, installed: true, version: "0.0.1", binaryPath: installedPath }),
          stderr: "",
        };
      }
      assert.notEqual(req.argv[0], "/bin/sh");
      assert.notEqual(req.argv[0], "powershell.exe");
      if (req.argv[0] === installedPath) {
        if (req.argv[1] === "version") {
          return { status: "exited", exitCode: 0, stdout: JSON.stringify({ version: "0.0.1" }), stderr: "" };
        }
        assert.deepEqual(req.argv, [installedPath, "ctl", "status", "--json"]);
        return {
          status: "exited",
          exitCode: 0,
          stdout: JSON.stringify({ ok: true, version: "0.0.1", serviceRunning: true, accounts: [] }),
          stderr: "",
        };
      }
      return { status: "failed_to_start", exitCode: 127, stdout: "", stderr: "" };
    },
  });
  hCustom.mock.context.dataDir = "D:\\morning\\data\\plugins\\douyin";

  const inst = await withMorning(hCustom, () => engineInstall({}), { handlerName: "engine-install" });
  assertStrictMoeJSON(inst.result);
  assert.equal(inst.result.binaryPath, "D:\\morning\\bin\\douyin-engine.exe");

  const st = await withMorning(hCustom, () => status({}), { handlerName: "status" });
  assertStrictMoeJSON(st.result);
  assert.equal(st.result.installed, true);

  const dc = await withMorning(hCustom, () => daemonControl({ action: "start" }), {
    handlerName: "daemon-control",
  });
  assertStrictMoeJSON(dc.result);
  assert.deepEqual(hCustom.serviceOps[0].argv, ["D:\\morning\\bin\\douyin-engine.exe", "daemon"]);
  assert.equal(hCustom.serviceOps[0].name, "daemon");
});
