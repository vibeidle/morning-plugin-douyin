import { createCtlHandler, validateAccountId } from "./common.js";

export default createCtlHandler({
  prepare(input) {
    const { accountId, err } = validateAccountId(input, { required: false });
    if (err) return { err };
    return { args: ["storage", "stats", ...(accountId ? ["--account", accountId] : []), "--json"] };
  },
});
