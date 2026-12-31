import {
  createCtlHandler,
  fail,
  hasControlChars,
  trimStr,
  validateAccountId,
} from "./common.js";

export default createCtlHandler({
  prepare(input) {
    const { accountId, err } = validateAccountId(input);
    if (err) return { err };
    const hasLabel = typeof input.label === "string";
    const label = hasLabel ? input.label.trim() : "";
    if (hasLabel && hasControlChars(label)) {
      return { err: fail("invalid_argument", "Remark label contains unsupported control characters.") };
    }
    const raw = trimStr(input.raw);
    if (!hasLabel && !raw) {
      return { err: fail("invalid_argument", "Provide a remark label or new login credentials to update.") };
    }
    return {
      accountId,
      args: [
        "account", "update", "--account", accountId,
        ...(hasLabel ? ["--label", label] : []),
        ...(raw ? ["--stdin"] : []),
        "--json",
      ],
      execOpts: raw ? { stdin: raw, redactStdin: true } : undefined,
      rawSecret: raw,
    };
  },
  notify: (_res, { accountId }) => ({ action: "account-update", extra: { accountId } }),
});
