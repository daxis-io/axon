# RoaringFormatSpec interoperability files

`bitmapwithoutruns.bin` and `bitmapwithruns.bin` are copied unmodified from
[RoaringBitmap/RoaringFormatSpec](https://github.com/RoaringBitmap/RoaringFormatSpec)
`testdata/`, at commit `188a7c75a9cea6b2b6d31efb604fab621e6a1b28`. Git blob SHAs:
`a99fd50aff79b98fa93b3219fc6226fa238d72e2` and `5ed243753e169295a32d6251db66180f23ceac06`.
The files are licensed under the Apache License 2.0. The full text is
[the upstream LICENSE](https://github.com/RoaringBitmap/RoaringFormatSpec/blob/master/LICENSE),
the same license as this crate.

The Java RoaringBitmap library wrote both files, via `SerializeToDiskExample.java`. Per the upstream
`testdata/README.md`, each holds the same values:

- every multiple of 1,000 in [0, 100000)
- every multiple of 3 in [300000, 600000)
- every value in [700000, 800000)

`bitmapwithoutruns.bin` is serialized without run containers. `bitmapwithruns.bin` is serialized after
`runOptimize()`, with run containers. The spec says every Roaring implementation must parse
both. `dv::tests::java_roaring_format_spec_files_decode` checks that the leaf's portable-format
validator decodes each one exactly, consuming every byte, both on its own and inside a Delta
`RoaringBitmapArray`.
