import {
  fail,
  notifyView,
  restartDaemonSafe,
  startDaemonService,
  stopDaemonService,
  stripUndefined,
} from "./common.js";

const ACTIONS = {
  start: () => ({ ok: true, service: startDaemonService() }),
  stop: () => ({ ok: true, service: stopDaemonService() }),
  restart: () => restartDaemonSafe(),
};

export default function daemonControl(input) {
  const action = input?.action;
  const run = ACTIONS[action];
  if (!run) return fail("daemon_action_invalid", "Unsupported daemon action.");
  try {
    const outcome = run();
    if (!outcome.ok) {
      return fail(
        outcome.err?.code || (outcome.phase === "stop" ? "service_stop_failed" : "service_control_failed"),
        outcome.err?.message ||
          (outcome.phase === "stop"
            ? "Failed to stop douyin-engine; restart aborted."
            : "Daemon control action failed."),
        outcome.phase === "stop" ? { service: outcome.service } : {},
      );
    }
    notifyView("daemon-control", { op: action });
    return stripUndefined({ ok: true, action, service: outcome.service });
  } catch (err) {
    return fail(err?.code || "service_control_failed", err?.message || "Daemon control action failed.");
  }
}
