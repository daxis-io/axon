# Binary transfer for private pinned reads

Both sides must opt in. Use the original JSON dispatcher unless the bound executor
supports the exact media type exported as `PINNED_BINARY`. Do not expose this
transport as a public endpoint. See [private dispatch](PRIVATE.md) for the
grant, snapshot and disclosure requirements.

Provide verified log bodies as Uint8Array values instead of base64 strings.
Pass `binary: true` to both `stagePinnedParquet` and `dispatchPinnedRead`.
Keep all input bytes owned by this query and immutable through dispatch.
Have the private executor call `await readPinnedPayload(request)` on that
media type. Reject unknown formats without a retry. To disable the format,
switch the caller to JSON first, then remove the receiver support.

The first eight bytes are two unsigned big-endian 32-bit lengths for the
entire frame and its UTF-8 JSON metadata. The metadata lists staged logs
and optional Parquet hints, with each body replaced by its byte length.
Raw bodies follow in log order, then hint order. No padding or trailing
data is allowed. Both ends cap a frame at 256 KiB. The protocol supports
one or two logs totaling 8 KiB and up to two hints of at most 64 KiB each.

Decoded bodies are views into a single query-local frame. Use the view's
byteOffset and byteLength for range reads and hashing. Never pass the whole
backing buffer as the individual object. The receiver still needs to check
the principal, grant, exact version, path membership, lengths, digests and
range permissions independently. The wire cap does not cover intermediate
allocations. Bound the host metadata before encoding it. The binary path
eliminates base64 conversions for staged inputs but still copies bytes
during framing and decodes JSON metadata. No latency guarantee is implied.
