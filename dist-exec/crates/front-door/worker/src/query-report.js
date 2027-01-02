// The orders-revenue-v1 report: revenue by day for one status. See QUERY.md.
import { requireQuery } from "./query-common.js";

const DAY_MS = 86400000;
// Revenue must fit on every day of the snapshot, whatever the request selects.
const ALWAYS_CHECKED = "paid";

// A real calendar date of the years 0001 to 9999, as YYYY-MM-DD.
export function isDay(text) {
  if (typeof text !== "string" || !/^\d{4}-\d\d-\d\d$/.test(text) || text.startsWith("0000")) return false;
  const time = Date.parse(text + "T00:00:00Z");
  return !Number.isNaN(time) && new Date(time).toISOString().startsWith(text);
}

// From days since 1970, or null outside those years.
function dayText(days) {
  const date = new Date(Number(days) * DAY_MS);
  const text = Number.isNaN(date.getTime()) ? "" : date.toISOString().slice(0, 10);
  return isDay(text) ? text : null;
}

// Every row of the snapshot is read and grouped. Without a WHERE clause the engine has
// nothing to skip, so the source checks cover every row and no answer depends on the
// writer's statistics. The request's values are applied to the groups and never reach SQL.
// The status is returned as bytes, to be compared exactly.
const SQL = "SELECT CAST(status AS BYTEA) AS status, CAST(CAST(day AS INT) AS BIGINT) AS day, COUNT(*) AS orders, " +
  "COUNT(CASE WHEN currency = 'USD' THEN amount_cents END) AS valid, " +
  "SUM(CAST(amount_cents AS DECIMAL(38, 0))) AS total, " +
  "(SELECT COUNT(DISTINCT order_id) FROM fixture) AS ids FROM fixture GROUP BY status, day";

export function planReport(params) {
  requireQuery(params && typeof params === "object" && Object.keys(params).sort().join() === "end_date,start_date,status" &&
    isDay(params.start_date) && isDay(params.end_date) && typeof params.status === "string", "invalid_request");
  const { start_date, end_date, status } = params;
  const inRange = day => start_date <= day && day < end_date;
  return {
    schema: [{ name: "order_id", type: "string" }, { name: "day", type: "date" }, { name: "status", type: "string" },
      { name: "currency", type: "string" }, { name: "amount_cents", type: "long" }],
    sql: SQL,
    engineColumns: ["status", "day", "orders", "valid", "total", "ids"],
    // As for count-sum-v1: the decimal sums are exact below this bound.
    admit: ({ maxRows }) => requireQuery(maxRows < 2n ** 63n, "resource_limit"),
    finish(groups) {
      let orders = 0n;
      const days = groups.map(group => {
        const day = group.day === null ? null : dayText(group.day);
        requireQuery(day && group.status !== null && group.valid === group.orders, "invalid_source");
        orders += group.orders;
        return { day, status: group.status, total_cents: group.total, order_count: group.orders };
      });
      // A null ID is not counted, and a repeated one is counted once.
      requireQuery(groups.every(({ ids }) => ids === orders), "invalid_source");
      // The same check covers the selected days when their totals are encoded.
      requireQuery(days.every(row => row.status !== ALWAYS_CHECKED || BigInt.asIntN(64, row.total_cents) === row.total_cents), "overflow");
      return days.filter(row => row.status === status && inRange(row.day)).sort((a, b) => a.day < b.day ? -1 : 1);
    },
    columns: [{ name: "day", type: "date" }, { name: "total_cents", type: "int64" }, { name: "order_count", type: "count" }],
    validRows: rows => rows.every(([day], i) => inRange(day) && (i === 0 || rows[i - 1][0] < day)),
  };
}
