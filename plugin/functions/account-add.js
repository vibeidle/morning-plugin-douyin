import {
  createCtlHandler,
  fail,
  getDaemonService,
  hasControlChars,
  notifyView,
  redactSecrets,
  startDaemonService,
  stripUndefined,
  trimStr,
} from "./common.js";

export default createCtlHandler({
  prepare(input) {
    const raw = trimStr(input.raw);
    if (!raw) return { err: fail("invalid_argument", "Please paste Douyin login credentials first.") };
    const label = trimStr(input.label);
    if (label && hasControlChars(label)) {
      return { err: fail("invalid_argument", "Remark label contains unsupported control characters.") };
    }
    return {
      args: ["account", "add", ...(label ? ["--label", label] : []), "--stdin", "--json"],
      execOpts: { stdin: raw, redactStdin: true },
      rawSecret: raw,
    };
  },
  post(res, { rawSecret }) {
    let service = getDaemonService();
    let autoStarted = false;
    let autoStartError = "";
    if ((!service || service.phase !== "running") && typeof globalThis.morning?.exec?.startService === "function") {
      try {
        service = startDaemonService();
        autoStarted = true;
      } catch (err) {
        autoStartError = redactSecrets(
          err?.message || "Account added, but auto-starting the engine failed. Please start it from Overview.",
          rawSecret,
        );
      }
    }
    const accountId = typeof res.account?.id === "string" ? res.account.id : "";
    notifyView("account-add", { accountId, created: Boolean(res.created), autoStarted });
    return stripUndefined({
      ...res,
      ok: true,
      service,
      autoStarted,
      ...(autoStartError ? { autoStartError } : {}),
    });
  },
});
