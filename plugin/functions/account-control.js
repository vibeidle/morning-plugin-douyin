import {
  createCtlHandler,
  fail,
  notifyView,
  stripUndefined,
  trimStr,
  validateAccountId,
} from "./common.js";

const VALID_ACTIONS = new Set(["start", "stop", "restart", "sync", "clear-auth", "remove"]);

export default createCtlHandler({
  prepare(input) {
    const action = input.action;
    if (!VALID_ACTIONS.has(action)) return { err: fail("invalid_argument", "Unsupported account action.") };
    const { accountId, err } = validateAccountId(input);
    if (err) return { err };
    return {
      action,
      accountId,
      args: ["account", action, "--account", accountId, ...(action === "remove" && input.purge === true ? ["--purge"] : []), "--json"],
    };
  },
  post(res, { action, accountId }) {
    if (action === "sync") {
      const results = Array.isArray(res.results) ? res.results : [];
      const entry =
        results.find(item => item && item.accountId === accountId) ||
        (results.length === 1 && !results[0]?.accountId ? results[0] : null);
      if (!entry || entry.ok !== true) {
        return fail(
          "sync_failed",
          trimStr(entry?.error) || "Sync failed. Check the account connection and try again.",
          { accountId, results },
        );
      }
    }
    notifyView("account-control", { op: action, accountId });
    return stripUndefined({ ok: true, ...res });
  },
});
