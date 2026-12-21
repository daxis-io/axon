# Turntable Preview orders v0 oracle

`orders-0.parquet` is the uncompressed 1,374-byte `qualification/axon-browser/negative_paid.parquet` from Turntable #90 at `292a5ae73a38f06f8cc9eadfd96d6ee2e72fd672`. Its SHA-256 is `41d79b628ad469567b33b3188d4361f25526cd5228b3799b63320b170c48ba94`.

Regenerate and compare the committed oracle from `apps/axon-web`:

```sh
uv run --no-project --python 3.11 --with pyarrow==22.0.0 \
  python3 -E -B tests/private-delta/check_turntable_ipc.py --generate-oracle |
  diff -u tests/private-delta/fixtures/turntable-orders/independent-oracle.json -
```

The generator checks the source digest, size, and compression, then reads the two orders with PyArrow and computes the filtered aggregate in Python. The expected output schema is for the editor projection. The date is cast to text and the sum to a signed 64-bit integer. Turntable #90 used a date and decimal projection for the same aggregate. Neither the generator nor the checker invokes the Worker to produce expected data.

The packaged Chromium test sends each captured Run stream to `check_turntable_ipc.py` on stdin. The Turntable entry reuses the schema and row comparison in `check_ipc.py`. The checker regenerates the oracle, compares it to the committed JSON, then checks the captured fields and rows. It reserializes and rejects streams with an altered type, name, field order, or nullability. The browser test compares the successful and recovery captures byte for byte and logs their SHA-256. Both streams measured `a5d6ae8f4b0eff5561b71a1326a6178fd092e5ecb9f50927b194bf84eb58c279` on the reviewed facade build. The gate enforces schema, values, and byte identity between the two captures.

CI provisions Python 3.11 and PyArrow 22.0.0 for the loopback candidate step. For a local candidate built with `VITE_AXON_TURNTABLE_PREVIEW_ORIGIN=https://127.0.0.1:4189`, set `AXON_RUNTIME_BUILD_SOURCE_COMMIT` and `AXON_TURNTABLE_EDITOR_CANDIDATE_DIR`, then run:

```sh
uv run --no-project --python 3.11 --with pyarrow==22.0.0 \
  node --experimental-strip-types --test tests/private-delta/turntable-editor.test.mjs
```
