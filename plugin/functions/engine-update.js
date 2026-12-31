import {
  createCtlHandler,
  fail,
  getDaemonService,
  notifyView,
  restartDaemonSafe,
  stripUndefined,
  validateOptionalChannel,
} from "./common.js";

const VALID_ACTIONS = new Set(["check", "apply"]);
const ACTIVE_PHASES = new Set(["running", "starting", "restarting"]);

export default createCtlHandler({
  prepare(input) {
    const action = input.action;
    if (!VALID_ACTIONS.has(action)) {
      return { err: fail("engine_update_action_invalid", "Unsupported engine update action.") };
    }
    const { channel, err } = validateOptionalChannel(input);
    if (err) return { err };
    return {
      action,
      args: ["update", action, ...(channel ? ["--channel", channel] : []), "--json"],
    };
  },
  post(result, { action }) {
    if (action !== "apply") return stripUndefined(result);
    let restarted = false;
    let service = getDaemonService();
    if (result.updated === true) {
      const shouldRestart = Boolean(
        service && (service.desiredState === "running" || ACTIVE_PHASES.has(service.phase)),
      );
      if (shouldRestart) {
        const outcome = restartDaemonSafe();
        if (!outcome.ok) {
          const fallback =
            outcome.phase === "stop"
              ? "Engine updated, but stopping the previous daemon failed. Please restart manually."
              : "Engine updated, but restarting the managed service failed. Please restart manually.";
          return stripUndefined({
            ...result,
            restarted: false,
            restartError: outcome.err?.message || fallback,
            service: outcome.service || service,
          });
        }
        service = outcome.service;
        restarted = true;
      }
      notifyView("engine-update", { op: action, version: result.version || "", restarted });
    }
    return stripUndefined({ ...result, restarted, service });
  },
});
