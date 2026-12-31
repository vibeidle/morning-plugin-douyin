import {
  compareSemVer,
  getDaemonService,
  isDevEngineVersion,
  MIN_ENGINE_VERSION,
  parseJSON,
  runCtl,
  runEngine,
  stripUndefined,
  trimStr,
} from "./common.js";

const isOutdatedVersion = version =>
  Boolean(version && !isDevEngineVersion(version) && compareSemVer(version, MIN_ENGINE_VERSION) < 0);

const notInstalledResponse = service =>
  stripUndefined({
    ok: true,
    installed: false,
    code: "not_installed",
    minEngineVersion: MIN_ENGINE_VERSION,
    engineOutdated: false,
    service,
    message: "douyin-engine is not installed.",
  });

export default function status() {
  const service = getDaemonService();
  const state = parseJSON(runCtl(["status", "--json"]));
  if (state.code === "not_installed") return notInstalledResponse(service);

  // Fall back to `version --json` only when `ctl status` fails (avoids extra process on normal refreshes).
  if (state.ok === false) {
    const versionInfo = parseJSON(runEngine(["version", "--json"]));
    if (versionInfo.code === "not_installed") return notInstalledResponse(service);
    const probedVersion = versionInfo.ok !== false ? trimStr(versionInfo.version) : "";
    return stripUndefined({
      ...state,
      installed: true,
      ...(probedVersion ? { version: probedVersion, engineVersion: probedVersion } : {}),
      minEngineVersion: MIN_ENGINE_VERSION,
      engineOutdated: isOutdatedVersion(probedVersion),
      service,
    });
  }

  const engineVersion = trimStr(state.version);
  return stripUndefined({
    ...state,
    ok: true,
    installed: true,
    version: engineVersion,
    engineVersion,
    minEngineVersion: MIN_ENGINE_VERSION,
    engineOutdated: isOutdatedVersion(engineVersion),
    service,
    serviceRunning: Boolean(state.serviceRunning),
    controlSocketReachable: Boolean(state.controlSocketReachable),
    accounts: Array.isArray(state.accounts) ? state.accounts : [],
  });
}
