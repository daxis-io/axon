// These identifiers are reserved for the isolated, empty refusal fixture.
export const owner = "11".repeat(32);
export const execution = "22".repeat(32);
export const profile = "33".repeat(32);
export const allowance = "1";
export const scope = "signed-refusal/";
export const target = "http://axon-count-dispatch.invalid/v3/count";

export function refusalBody() {
  return JSON.stringify({
    contract_version: 3,
    identity: { execution_id: execution },
    deadline_at_ms: Date.now() + 20_000,
  });
}
