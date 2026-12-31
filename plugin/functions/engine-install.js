import {
  notifyView,
  parseJSON,
  runEngineInstall,
  stripUndefined,
  validateOptionalChannel,
} from "./common.js";

export default function engineInstall(input) {
  const checkOnly = input?.checkOnly === true;
  const { channel, err } = validateOptionalChannel(input);
  if (err) return err;
  const result = parseJSON(runEngineInstall({ checkOnly, channel }));
  if (!checkOnly && result.ok !== false) {
    notifyView("engine-install", { version: result.version || "" });
  }
  return stripUndefined(result);
}
