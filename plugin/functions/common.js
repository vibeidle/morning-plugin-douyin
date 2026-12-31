export const DAEMON_SERVICE_NAME = "daemon";
export const MIN_ENGINE_VERSION = "0.0.1";
export const ENGINE_INSTALL_SH_URL =
  "https://raw.githubusercontent.com/vibeidle/morning-plugin-douyin/main/scripts/install.sh";
export const ENGINE_INSTALL_PS1_URL =
  "https://raw.githubusercontent.com/vibeidle/morning-plugin-douyin/main/scripts/install.ps1";

export const resolveAndExec =
  'if [ -n "$MORNING_HOME" ] && [ -x "$MORNING_HOME/bin/douyin-engine" ]; then exec "$MORNING_HOME/bin/douyin-engine" "$@"; elif [ -x "$HOME/.morning/bin/douyin-engine" ]; then exec "$HOME/.morning/bin/douyin-engine" "$@"; elif command -v douyin-engine >/dev/null 2>&1; then exec douyin-engine "$@"; else exit 127; fi';

const SECRET_COOKIE_PATTERNS = [
  /(sessionid(?:_ss)?|sid_guard|sid_tt|uid_tt(?:_ss)?|ttwid|passport_csrf_token(?:_default)?|skey|odin_tt|csrf_session_id|d_ticket)\s*=\s*[^;\s'"`,}]+/gi,
  /(cookie\s*:\s*)[^\r\n'"]+/gi,
  /(-b|--cookie)\s+(['"])(?:(?!\2).)*\2/gi,
];

const SENSITIVE_KEYS = new Set([
  "raw", "cookie", "cookies", "sessionid", "sessionid_ss",
  "sid_guard", "sid_tt", "uid_tt", "skey", "ttwid", "stdin",
]);

const isRecord = v => v !== null && typeof v === "object" && !Array.isArray(v);
export const trimStr = v => (typeof v === "string" ? v.trim() : "");

/** Recursively strips undefined values and normalizes non-finite numbers for moejs strict JSON. */
export function stripUndefined(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (Array.isArray(value)) return value.filter(v => v !== undefined).map(stripUndefined);
  if (!isRecord(value)) return null;
  const out = {};
  for (const [k, v] of Object.entries(value)) {
    if (v !== undefined) out[k] = stripUndefined(v);
  }
  return out;
}

export const fail = (code, error, extra = {}) =>
  stripUndefined({ ok: false, code, error, ...extra });

export function isDevEngineVersion(raw) {
  return typeof raw === "string" && /^0\.0\.0-dev(?:[.+_-].*)?$/i.test(raw.trim().replace(/^v/i, ""));
}

export function isWindowsHost() {
  return (
    globalThis.morning?.context?.os === "windows" ||
    (typeof globalThis.morning?.platform === "string" &&
      globalThis.morning.platform.toLowerCase().startsWith("win"))
  );
}

function joinPath(isWin, base, ...segments) {
  if (typeof base !== "string" || !base.trim()) return "";
  const sep = isWin ? "\\" : "/";
  const trimmed = (isWin ? base.replace(/\//g, "\\") : base).replace(isWin ? /\\+$/ : /\/+$/, "");
  return trimmed ? [trimmed, ...segments].join(sep) : "";
}

function deriveMorningHomeFromDataDir(isWin, dataDir) {
  const raw = trimStr(dataDir);
  if (!raw) return "";
  const sep = isWin ? "\\" : "/";
  const clean = (isWin ? raw.replace(/\//g, "\\") : raw).replace(isWin ? /\\+$/ : /\/+$/, "");
  const parts = isWin ? clean.split(sep).filter(Boolean) : clean.split(sep);
  const n = parts.length;
  const eq = (a, b) => (isWin ? a.toLowerCase() === b : a === b);
  if (n >= 4 && eq(parts[n - 3], "data") && eq(parts[n - 2], "plugins")) {
    return parts.slice(0, -3).join(sep) || (isWin ? "" : "/");
  }
  return "";
}

export function resolveWindowsMorningHome(ctx = globalThis.morning?.context || {}) {
  const home = trimStr(ctx?.morningHome);
  if (home) return home.replace(/\//g, "\\").replace(/\\+$/, "");
  return deriveMorningHomeFromDataDir(true, trimStr(ctx?.dataDir) || trimStr(ctx?.paths?.dataDir));
}

export function resolveWindowsInstallDir(ctx = globalThis.morning?.context || {}) {
  const morningHome = resolveWindowsMorningHome(ctx);
  if (morningHome) return joinPath(true, morningHome, "bin");
  const homeDir = trimStr(ctx?.homeDir);
  return homeDir ? joinPath(true, homeDir, ".morning", "bin") : "";
}

export function engineCandidates(
  isWin = isWindowsHost(),
  homeDir = globalThis.morning?.context?.homeDir || "",
  morningHome = isWin ? resolveWindowsMorningHome() : "",
) {
  const bin = isWin ? "douyin-engine.exe" : "douyin-engine";
  const raw = [
    ...(isWin && morningHome ? [joinPath(true, morningHome, "bin", bin)] : []),
    joinPath(isWin, homeDir, ".morning", "bin", bin),
    bin,
  ];
  const seen = new Set();
  return raw.filter(c => {
    if (!c) return false;
    const key = isWin ? c.toLowerCase() : c;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

function waitForJob(started) {
  let result;
  do {
    result = morning.exec.wait({ jobID: started.jobID, timeoutSeconds: 5 });
  } while (result.status === "running");
  return result;
}

function resolveWindowsEngineBin() {
  const candidates = engineCandidates(true);
  if (candidates.length <= 1 || typeof globalThis.morning?.exec?.start !== "function") {
    return candidates[0] || "douyin-engine.exe";
  }
  for (const candidate of candidates) {
    try {
      const res = waitForJob(morning.exec.start({ argv: [candidate, "version", "--json"] }));
      if (res && res.status !== "failed_to_start") return candidate;
    } catch {}
  }
  return candidates[0] || "douyin-engine.exe";
}

export function daemonArgv() {
  return isWindowsHost()
    ? [resolveWindowsEngineBin(), "daemon"]
    : ["/bin/sh", "-c", resolveAndExec, "douyin-engine", "daemon"];
}

export const isValidArgToken = v =>
  typeof v === "string" && v.length > 0 && !v.startsWith("-") && !/[\u0000-\u001f\u007f]/.test(v);

export const isValidAccountId = v =>
  typeof v === "string" && /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/.test(v);

export const hasControlChars = v =>
  typeof v === "string" && /[\u0000-\u001f\u007f]/.test(v);

export function validateOptionalChannel(input) {
  const ch = trimStr(input?.channel);
  if (!ch) return { channel: undefined };
  if (!isValidArgToken(ch)) return { err: fail("invalid_argument", "Invalid release channel name.") };
  return { channel: ch };
}

export function validateAccountId(input, { required = true, error } = {}) {
  if (!required && (input?.accountId === undefined || input.accountId === "")) {
    return { accountId: "" };
  }
  const accountId = trimStr(input?.accountId);
  if (!isValidAccountId(accountId)) {
    return { err: fail("invalid_argument", error || (required ? "A valid account ID is required." : "Invalid account ID.")) };
  }
  return { accountId };
}

const psSingleQuote = value => `'${String(value).replace(/'/g, "''")}'`;

export function installPowerShellCommand(options = {}) {
  const flags = ["-Json"];
  if (options?.checkOnly === true) flags.push("-Check");
  if (isValidArgToken(options?.channel)) flags.push("-Channel", psSingleQuote(options.channel));
  const installDir = trimStr(options?.installDir) || resolveWindowsInstallDir();
  if (installDir && !hasControlChars(installDir)) {
    flags.push("-InstallDir", psSingleQuote(installDir));
  }
  return `$ProgressPreference='SilentlyContinue';$ErrorActionPreference='Stop';$u=New-Object System.Text.UTF8Encoding($false);try{[Console]::OutputEncoding=$u}catch{};try{[Net.ServicePointManager]::SecurityProtocol=[Net.ServicePointManager]::SecurityProtocol -bor 3072;[string]$s=Invoke-RestMethod -UseBasicParsing -Uri '${ENGINE_INSTALL_PS1_URL}';& ([scriptblock]::Create($s.TrimStart([char]0xFEFF))) ${flags.join(" ")};if($LASTEXITCODE){exit $LASTEXITCODE}}catch{$w=New-Object System.IO.StreamWriter([Console]::OpenStandardError(),$u);$w.WriteLine($_.Exception.Message);$w.Flush();exit 1}`;
}

export function runEngineInstall(options = {}) {
  const args = ["--json"];
  if (options?.checkOnly === true) args.push("--check");
  if (isValidArgToken(options?.channel)) args.push("--channel", options.channel);
  const argv = isWindowsHost()
    ? ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", installPowerShellCommand(options)]
    : ["/bin/bash", "-c", `set -o pipefail; curl -fsSL '${ENGINE_INSTALL_SH_URL}' | /bin/bash -s -- "$@"`, "douyin-engine-install", ...args];
  return waitForJob(morning.exec.start({ argv }));
}

/**
 * Executes `douyin-engine <args...>` relying on injected MORNING_PLUGIN_DATA_DIR.
 * On Windows, directly iterates candidate .exe paths without /bin/sh or PowerShell.
 */
export function runEngine(args, options = {}) {
  const execOpts = {};
  if (options?.stdin !== undefined) {
    execOpts.stdin = typeof options.stdin === "string" ? options.stdin : JSON.stringify(options.stdin);
  }
  if (options?.redactStdin === true) execOpts.redactStdin = true;

  if (isWindowsHost()) {
    let last;
    for (const candidate of engineCandidates(true)) {
      last = waitForJob(morning.exec.start({ argv: [candidate, ...args], ...execOpts }));
      if (last.status !== "failed_to_start") return last;
    }
    return last;
  }
  return waitForJob(
    morning.exec.start({ argv: ["/bin/sh", "-c", resolveAndExec, "douyin-engine", ...args], ...execOpts }),
  );
}

export const runCtl = (args, options = {}) => runEngine(["ctl", ...args], options);

function collectSecretTokens(rawInput) {
  const trimmed = trimStr(rawInput);
  if (!trimmed) return [];
  const tokens = new Set();
  if (trimmed.length >= 4) tokens.add(trimmed);
  const pairRegex = /(?:^|[;\s'"`{,])([A-Za-z0-9_.-]+)\s*=\s*([^;\s'"`,}]+)/g;
  for (let m; (m = pairRegex.exec(trimmed)) !== null; ) {
    if (m[2] && m[2].length >= 6) {
      tokens.add(m[2]);
      tokens.add(`${m[1]}=${m[2]}`);
    }
  }
  try {
    const parsed = JSON.parse(trimmed);
    const items = Array.isArray(parsed) ? parsed : isRecord(parsed) ? [parsed] : [];
    for (const item of items) {
      if (isRecord(item) && typeof item.value === "string" && item.value.length >= 6) {
        tokens.add(item.value);
      }
    }
  } catch {}
  return Array.from(tokens).sort((a, b) => b.length - a.length);
}

export function redactSecrets(text, rawInput = "") {
  if (typeof text !== "string" || !text) return "";
  let out = text;
  for (const token of collectSecretTokens(rawInput)) {
    if (token && out.includes(token)) out = out.split(token).join("[REDACTED]");
  }
  for (const pattern of SECRET_COOKIE_PATTERNS) {
    out = out.replace(pattern, "[REDACTED]");
  }
  return out;
}

export function sanitizeValue(value, rawInput = "") {
  if (typeof value === "string") return redactSecrets(value, rawInput);
  if (Array.isArray(value)) return value.filter(v => v !== undefined).map(v => sanitizeValue(v, rawInput));
  if (!isRecord(value)) return value;
  const out = {};
  for (const [k, v] of Object.entries(value)) {
    if (v !== undefined && !SENSITIVE_KEYS.has(k.toLowerCase())) out[k] = sanitizeValue(v, rawInput);
  }
  return out;
}

function tryParseErrorJSON(text) {
  const trimmed = trimStr(text);
  if (!trimmed) return null;
  const candidates = [trimmed, ...trimmed.split(/\r?\n/).reverse().map(l => l.trim()).filter(l => l.startsWith("{"))];
  for (const candidate of candidates) {
    try {
      const parsed = JSON.parse(candidate);
      if (isRecord(parsed)) return parsed;
    } catch {}
  }
  return null;
}

export function parseJSON(result, { rawSecret = "" } = {}) {
  const { status, exitCode, stdout, stderr } = result || {};
  const exitExtra = typeof exitCode === "number" ? { exitCode } : {};
  if (status === "failed_to_start" || exitCode === 127) {
    return fail("not_installed", "douyin-engine executable not found.", {
      exitCode: typeof exitCode === "number" ? exitCode : 127,
    });
  }
  if (status !== "exited" || exitCode !== 0) {
    for (const candidate of [stderr, stdout]) {
      const parsed = tryParseErrorJSON(candidate);
      if (parsed && (parsed.message || parsed.error || parsed.code)) {
        const hint = trimStr(parsed.hint);
        const detail = trimStr(parsed.detail);
        return fail(
          trimStr(parsed.code) || "command_failed",
          redactSecrets(String(parsed.message || parsed.error || "douyin-engine command failed."), rawSecret),
          {
            ...(hint ? { hint: redactSecrets(hint, rawSecret) } : {}),
            ...(detail ? { detail: redactSecrets(detail, rawSecret) } : {}),
            ...exitExtra,
          },
        );
      }
    }
    const errText = trimStr(stderr)
      ? redactSecrets(trimStr(stderr), rawSecret)
      : `douyin-engine command failed (${status || "unknown"}).`;
    return fail("command_failed", errText, exitExtra);
  }

  const trimmed = trimStr(stdout);
  if (!trimmed) return { ok: true };
  try {
    return stripUndefined(sanitizeValue(JSON.parse(trimmed), rawSecret));
  } catch {
    return fail("invalid_json", "douyin-engine command did not return valid JSON.", { exitCode: 0 });
  }
}

export function compareSemVer(a, b) {
  const parse = v => {
    const [core, pre = ""] = String(v || "").trim().replace(/^v/i, "").split("+")[0].split("-", 2);
    const parts = core.split(".").map(n => Number.parseInt(n, 10));
    return parts.length === 3 && parts.every(Number.isFinite) ? [...parts, pre] : null;
  };
  const pa = parse(a);
  const pb = parse(b);
  if (!pa || !pb) return 0;
  for (let i = 0; i < 3; i++) {
    if (pa[i] !== pb[i]) return pa[i] < pb[i] ? -1 : 1;
  }
  if (!pa[3] && pb[3]) return 1;
  if (pa[3] && !pb[3]) return -1;
  return pa[3] === pb[3] ? 0 : pa[3] < pb[3] ? -1 : 1;
}

export function pickServiceFields(svc) {
  if (!isRecord(svc)) return null;
  return stripUndefined({
    package: typeof svc.package === "string" ? svc.package : "",
    name: typeof svc.name === "string" ? svc.name : DAEMON_SERVICE_NAME,
    argv: Array.isArray(svc.argv) ? svc.argv : [],
    desiredState: typeof svc.desiredState === "string" ? svc.desiredState : "",
    phase: typeof svc.phase === "string" ? svc.phase : "",
    restartCount: typeof svc.restartCount === "number" ? svc.restartCount : 0,
    updatedAt: typeof svc.updatedAt === "string" ? svc.updatedAt : "",
    ...(typeof svc.cwd === "string" && svc.cwd ? { cwd: svc.cwd } : {}),
    ...(typeof svc.failure === "string" && svc.failure ? { failure: svc.failure } : {}),
    ...(typeof svc.startedAt === "string" && svc.startedAt ? { startedAt: svc.startedAt } : {}),
    ...(svc.digestMismatch === true ? { digestMismatch: true } : {}),
  });
}

export function getDaemonService() {
  if (typeof globalThis.morning?.exec?.listServices !== "function") return null;
  try {
    const services = morning.exec.listServices();
    return Array.isArray(services)
      ? pickServiceFields(services.find(item => item && item.name === DAEMON_SERVICE_NAME))
      : null;
  } catch {
    return null;
  }
}

export const startDaemonService = () =>
  pickServiceFields(morning.exec.startService({ name: DAEMON_SERVICE_NAME, argv: daemonArgv() }));

export const stopDaemonService = () =>
  pickServiceFields(morning.exec.stopService({ name: DAEMON_SERVICE_NAME }));

export function isServiceNotFoundOrStoppedError(err) {
  if (!err) return false;
  const code = trimStr(err.code).toLowerCase();
  if (code === "not_found" || code === "service_not_found" || code === "already_stopped" || code === "not_running") {
    return true;
  }
  const msg = typeof err.message === "string" ? err.message : String(err);
  return /not\s+found|no\s+such\s+service|already\s+stopped|not\s+running/i.test(msg);
}

/**
 * Fail-closed daemon restart: aborts before startDaemonService if stopDaemonService
 * fails with anything other than not-found / already-stopped.
 */
export function restartDaemonSafe() {
  try {
    stopDaemonService();
  } catch (err) {
    if (!isServiceNotFoundOrStoppedError(err)) {
      return { ok: false, phase: "stop", err, service: getDaemonService() };
    }
  }
  try {
    return { ok: true, service: startDaemonService() };
  } catch (err) {
    return { ok: false, phase: "start", err, service: getDaemonService() };
  }
}

export function notifyView(action, extra = {}) {
  try {
    globalThis.morning?.views?.post?.("status.changed", stripUndefined({ action, ...extra }));
  } catch {}
}

/**
 * Declarative wrapper for ctl-backed handlers: validates input, invokes `runCtl`,
 * parses/redacts JSON, runs optional post-processing and view notification.
 */
export function createCtlHandler({ prepare, post, notify }) {
  return function handler(input) {
    const prep = prepare(input || {});
    if (prep.err) return prep.err;
    const res = parseJSON(
      runCtl(prep.args, prep.execOpts),
      prep.rawSecret ? { rawSecret: prep.rawSecret } : {},
    );
    if (res.ok === false) return res;
    if (post) return post(res, prep);
    if (notify) {
      const payload = notify(res, prep);
      if (payload) notifyView(payload.action, payload.extra);
    }
    return stripUndefined({ ok: true, ...res });
  };
}
