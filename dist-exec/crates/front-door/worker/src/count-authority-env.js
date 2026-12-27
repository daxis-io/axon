// Authority mode has a fixed loopback transport and two private signing inputs.
const RECEIVER_KEYS = new Set(["COUNT_LOOPBACK_LISTEN", "LEAF_SHARED_SECRET", "COUNT_DISPATCH_HMAC_KEY"]);

export function snapshotAuthorityReceiverEnv(env) {
  if (env === null || typeof env !== "object") throw new Error("COUNT authority receiver environment is unavailable");
  const snapshot = {};
  for (const key of Object.keys(env)) {
    if (!RECEIVER_KEYS.has(key)) throw new Error("COUNT authority receiver environment is unavailable");
    const value = env[key];
    if (typeof value !== "string") throw new Error("COUNT authority receiver environment is unavailable");
    snapshot[key] = value;
  }
  return Object.freeze(snapshot);
}
