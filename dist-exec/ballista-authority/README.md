# Ballista job authority

Call the SQLite Durable Object through private RPC using
`stub.request({ protocol: 1, op, ...args })`. Private-only access and role separation must be enforced by the integrating
service. Anyone holding the binding can call any operation today. The caller
supplies the verified tenant and principal. Restrict `open`, `stop` and
`overview` to operators, allow the Runner to call `overview`, and
`confirmStopped` to the Runner after it has proved the job cannot start or
run again. The default HTTP handler returns 404.

A new instance with empty storage starts closed. `open` sets the total
allowance in whole micro-dollars against the expected generation (initially
zero). Reservations are permanent. The job limits are pilot values in
`LIMITS`. A submission supplies a duration in milliseconds and may lower its
debit limits. Every job reserves the same fixed ceiling even when it lowers
its limits. Before deployment, prove the ceiling covers every maximum debit
kind together, including upload read-backs and retention, plus job overhead.
No current price bound is established. Each successful debit authorizes one send. A repeated
debit spends again. A debit beyond the remaining limit closes the job without
granting the send.

A successful first submission returns the only copy of the launch token sent
to the caller. A submission replay returns the current job view. Bind the
first boot before debiting or publishing. STOP fences active work and first
publication in the authority transaction. Published results stay readable.
The Runner receives the deadline and lifetime end and owns physical shutdown.

The slot reopens on a stop confirmation or at deadline plus two minutes.
Unconfirmed jobs still count toward the two-container cap. Persisted admission
order keeps a retired predecessor from taking the slot back from its successor
after a backward clock jump. With no successor, a backward clock jump can
temporarily delay admission. Review spending and publications before reopening
after any storage restore.

## Result files

Bind `ResultStore` and `ResultReader` as private RPC entrypoints with the
`AUTHORITY` Durable Object and the private `RESULTS` R2 bucket. Pass verified
owner identity to the reader. A write spends one upload debit before sending
a create-only PUT. That unit must cover the write and up to one read-back. The
debit is the authorization boundary. An authorized send can land after STOP,
and recording is fenced again before the file becomes eligible for publication.

Parts are opaque IPC streams of up to 8 MiB. The authority publishes the exact
contiguous list (1 to 1,000 parts) and its byte count in one transaction.
The reader checks publication and owner on each call and verifies the whole
part against its published checksum. Use schema-version 1 storage for this
revision. An unversioned authority from the draft is refused, as are unknown
versions.

Run `npm ci --ignore-scripts --no-audit --no-fund`, `npm run lint`, and `npm test`
in this directory. Tests run local workerd over loopback with isolated SQLite
and R2 storage. The test runner checks the full named test manifest and verifies
17 guards by removing each check in a temporary copy.
