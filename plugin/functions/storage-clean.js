import { createCtlHandler, fail, trimStr, validateAccountId } from "./common.js";

export default createCtlHandler({
  prepare(input) {
    const target = trimStr(input.target) || "media";
    if (target !== "media") return { err: fail("invalid_argument", "Only media cache cleanup is supported.") };
    const { accountId, err } = validateAccountId(input, { required: false });
    if (err) return { err };
    return {
      target,
      accountId,
      args: ["storage", "clean", ...(accountId ? ["--account", accountId] : []), "--target", target, "--json"],
    };
  },
  notify: (_res, { target, accountId }) => ({
    action: "storage-clean",
    extra: { target, ...(accountId ? { accountId } : {}) },
  }),
});
