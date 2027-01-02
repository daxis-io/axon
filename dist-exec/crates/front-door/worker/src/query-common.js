// Shared by snapshot admission, the private query Worker and its trusted host.
export class QueryError extends Error {
  name = "QueryError";
  constructor(code) {
    super(code);
    this.code = code;
  }
}

export const requireQuery = (ok, code) => { if (!ok) throw new QueryError(code); };

export async function sha256(bytes) {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, b => b.toString(16).padStart(2, "0")).join("");
}
