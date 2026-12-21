export const TABLE_ROOT = "r2://axon-dist-bench-fixtures/engine-smoke-20261210/paid-revenue/";
export const OUTPUT_ROOT = "r2://rows-exchange/rows/";
export const STOP_URL = "https://stop.internal/v1/status";

export function canonical(value) {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value !== null && typeof value === "object") {
    return "{" + Object.keys(value).sort().map(key =>
      JSON.stringify(key) + ":" + canonical(value[key])
    ).join(",") + "}";
  }
  return JSON.stringify(value);
}
