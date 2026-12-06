use axon_scan_task::{
    location::{LocationError, TableRoot},
    DeletionVectorDescriptorV1, DvStorageTypeV1,
};

fn dv(kind: DvStorageTypeV1, path: &str) -> DeletionVectorDescriptorV1 {
    DeletionVectorDescriptorV1 {
        storage_type: kind,
        path_or_inline_dv: path.into(),
        offset: None,
        size_in_bytes: 4,
        cardinality: 1,
    }
}
fn root() -> TableRoot {
    TableRoot::parse("s3://bucket/tables/t1/").unwrap()
}

#[test]
fn relative_and_absolute_locations_are_canonical_and_decoded_once() {
    let r = root();
    for (path, url, key) in [
        (
            "a.parquet",
            "s3://bucket/tables/t1/a.parquet",
            "tables/t1/a.parquet",
        ),
        (
            "letter=a%253Ab/p.parquet",
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet",
            "tables/t1/letter=a%3Ab/p.parquet",
        ),
        (
            "S3://bucket/tables/t1/%41%7e%7E",
            "s3://bucket/tables/t1/A~~",
            "tables/t1/A~~",
        ),
        (
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet",
            "s3://bucket/tables/t1/letter=a%253Ab/p.parquet",
            "tables/t1/letter=a%3Ab/p.parquet",
        ),
    ] {
        let resolved = r.resolve_file(path).unwrap();
        assert_eq!(resolved.url, url);
        assert_eq!(resolved.object_key, key);
    }
    let r = TableRoot::parse("file:///data/my%20table").unwrap();
    assert_eq!(
        r.resolve_file("file:///data/my table/x").unwrap().url,
        "file:///data/my%20table/x"
    );
    assert_eq!(r.resolve_file("x").unwrap().object_key, "data/my table/x");
}

#[test]
fn roots_preserve_bare_and_encoded_roots_and_reject_invalid_spellings() {
    for (base, expected) in [
        ("file:///", "file:///x"),
        ("file://", "file:///x"),
        ("s3://bucket", "s3://bucket/x"),
        ("s3://bucket/", "s3://bucket/x"),
        ("file:///data/t/", "file:///data/t/x"),
        ("file:///data/t", "file:///data/t/x"),
        ("s3://b/t%20x/", "s3://b/t%20x/x"),
        ("s3://b/a%252Fb/", "s3://b/a%252Fb/x"),
    ] {
        assert_eq!(
            TableRoot::parse(base)
                .unwrap()
                .resolve_file("x")
                .unwrap()
                .url,
            expected,
            "{base}"
        );
    }
    for bad in [
        "relative/root",
        "s3://",
        "s3://bucket//",
        "s3://bucket///",
        "file:///data/t//",
        "file:///data/t///",
        "s3://b//t",
        "file:////x",
        "s3://b/t//u/",
        "s3://bucket/t%2F",
        "s3://bucket/t%2f/u/",
        "s3://b/a%2Fb",
        "s3://b/a%5Cb",
        "s3://b/a%00b",
        "s3://b/%2e%2e/",
        "s3://b/t/../u",
        "s3://b/t/./u",
        "s3://b/t%zz/",
        "s3://b/t/%+2",
        "s3://b/t?x",
        "s3://b/t#x",
        "s3://b/t%3Fx",
        "s3://b/t%23x",
    ] {
        assert!(TableRoot::parse(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn rejects_cross_store_and_unsafe_or_outside_paths() {
    let r = root();
    for bad in [
        "s3://other/tables/t1/x",
        "gs://bucket/tables/t1/x",
        "s3://user@bucket/tables/t1/x",
        "s3://user:secret@bucket/tables/t1/x",
        "s3://bucket:443/tables/t1/x",
        "s3://BUCKET/tables/t1/x",
    ] {
        assert_eq!(r.resolve_file(bad), Err(LocationError::CrossStore), "{bad}");
    }
    assert_eq!(
        TableRoot::parse("http://host/t/")
            .unwrap()
            .resolve_file("http://host:80/t/x"),
        Err(LocationError::CrossStore)
    );
    for bad in [
        "",
        "/abs",
        "../x",
        "a/../x",
        "a/../../x",
        "a/./b",
        "./a",
        "a//b",
        "a/",
        "%2e%2e/x",
        "%2E%2E/x",
        "a%2F..%2F..%2Fx",
        "x%5C..%5Cy",
        "x\\y",
        "x%00y",
        "x?y",
        "x#y",
        "x%3Fy",
        "x%23y",
        "%zz",
        "%ff",
        "%+2",
        "%-2",
        "%2",
        "%",
        "%%",
        "%%41",
        "% 2",
        "%c3%28",
        "s3://bucket/tables/t10/x",
        "s3://bucket/tables/t1",
        "s3://bucket/tables/t1/",
        "s3://bucket/tables/t1/%2e%2e/t2/x",
        "s3://bucket/tables/t1/a/../b",
        "s3://bucket/tables/t2/x",
    ] {
        assert!(r.resolve_file(bad).is_err(), "{bad:?}");
    }
    for base in ["file:///", "file://"] {
        let r = TableRoot::parse(base).unwrap();
        for bad in [
            "file:///",
            "file:////x",
            "file://host/x",
            "s3://b/x",
            "../x",
        ] {
            assert!(r.resolve_file(bad).is_err(), "{base} {bad}");
        }
    }
    for base in ["s3://bucket", "s3://bucket/"] {
        let r = TableRoot::parse(base).unwrap();
        for bad in [
            "s3://bucket",
            "s3://bucket/",
            "s3://bucket2/x",
            "s3://bucket//x",
        ] {
            assert!(r.resolve_file(bad).is_err(), "{base} {bad}");
        }
    }
}

#[test]
fn deletion_vector_uuid_examples_and_prefixes() {
    let r = root();
    const UUID: &str = "vBn[lx{q8@P<9BNH/isA";
    for (encoded, path) in [
        (
            "ab^-aqEH.-t@S}K{vb[*k^",
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin",
        ),
        (
            UUID,
            "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin",
        ),
    ] {
        let result = r
            .resolve_deletion_vector(&dv(DvStorageTypeV1::Uuid, encoded))
            .unwrap()
            .unwrap();
        assert_eq!(result.url, format!("s3://bucket/tables/t1/{path}"));
        assert_eq!(result.object_key, format!("tables/t1/{path}"));
    }
    for prefix in ["", "ab", "a_b", "ab/cd", "a.b", "a%20b"] {
        assert!(
            r.resolve_deletion_vector(&dv(DvStorageTypeV1::Uuid, &format!("{prefix}{UUID}")))
                .is_ok(),
            "{prefix:?}"
        );
    }
    for prefix in [
        "s3://other/",
        "s3:",
        "x:y",
        "a/x:y",
        "/",
        "/a",
        "a?b",
        "a#b",
        "a\\b",
        "a\0b",
        "..",
        "../",
        "a/..",
        ".",
        "./a",
        "%2e%2e",
        "%2E%2E/a",
        "a%2F..",
        "a%2Fb",
        "a/",
        "a//b",
        "a%5Cb",
        "a%00b",
        "%zz",
        "%+2",
        "a%2",
        "x%3Ay",
        "x%3Fy",
        "x%23y",
    ] {
        assert!(
            r.resolve_deletion_vector(&dv(DvStorageTypeV1::Uuid, &format!("{prefix}{UUID}")))
                .is_err(),
            "{prefix:?}"
        );
    }
    for bad in [
        "short",
        "~~~~~~~~~~~~~~~~~~~~",
        "#####vBn[lx{q8@P<9BN",
        "####################",
    ] {
        assert!(
            r.resolve_deletion_vector(&dv(DvStorageTypeV1::Uuid, bad))
                .is_err(),
            "{bad:?}"
        );
    }
}

#[test]
fn deletion_vector_inline_and_absolute_rules() {
    let r = root();
    assert_eq!(
        r.resolve_deletion_vector(&dv(DvStorageTypeV1::Inline, "arbitrary inline bytes"))
            .unwrap(),
        None
    );
    assert_eq!(
        r.resolve_deletion_vector(&dv(
            DvStorageTypeV1::AbsolutePath,
            "s3://bucket/tables/t1/dv.bin"
        ))
        .unwrap()
        .unwrap()
        .object_key,
        "tables/t1/dv.bin"
    );
    for bad in [
        "dv.bin",
        "/dv.bin",
        "s3://other/tables/t1/dv",
        "s3://bucket/tables/t1/%3F",
        "s3://bucket/tables/t1/%23",
    ] {
        assert!(
            r.resolve_deletion_vector(&dv(DvStorageTypeV1::AbsolutePath, bad))
                .is_err(),
            "{bad}"
        );
    }
}

#[test]
fn single_slash_file_uris_and_scheme_detection() {
    let r = TableRoot::parse("file:///tmp/t/").unwrap();
    assert_eq!(
        r.resolve_file("file:/tmp/t/x.parquet").unwrap().url,
        "file:///tmp/t/x.parquet"
    );
    assert_eq!(
        r.resolve_file("file:/other/x"),
        Err(LocationError::OutsideRoot)
    );
    assert!(matches!(
        r.resolve_file("a:b/x.parquet"),
        Err(LocationError::Invalid(_))
    ));
    assert_eq!(
        r.resolve_deletion_vector(&dv(DvStorageTypeV1::AbsolutePath, "file:/tmp/t/dv.bin"))
            .unwrap()
            .unwrap()
            .url,
        "file:///tmp/t/dv.bin"
    );
    assert_eq!(
        r.resolve_file("file://localhost/tmp/t/x").unwrap().url,
        "file:///tmp/t/x"
    );
    assert_eq!(
        TableRoot::parse("file:/tmp/t/")
            .unwrap()
            .resolve_file("x")
            .unwrap()
            .url,
        "file:///tmp/t/x"
    );
    assert_eq!(
        TableRoot::parse("file://localhost/tmp/t")
            .unwrap()
            .resolve_file("file:/tmp/t/x")
            .unwrap()
            .url,
        "file:///tmp/t/x"
    );
    assert_eq!(
        r.resolve_file("col=val:x/p.parquet").unwrap().object_key,
        "tmp/t/col=val:x/p.parquet"
    );
    assert_eq!(
        r.resolve_file("1foo:bar/x").unwrap().object_key,
        "tmp/t/1foo:bar/x"
    );
}

#[test]
fn only_file_urls_drop_a_localhost_authority() {
    // `file://localhost` is the empty file authority; for any other scheme `localhost` is a host.
    let r = TableRoot::parse("hdfs://localhost/t").unwrap();
    let resolved = r.resolve_file("x.parquet").unwrap();
    assert_eq!(resolved.url, "hdfs://localhost/t/x.parquet");
    assert_eq!(resolved.object_key, "t/x.parquet");
    assert_eq!(
        r.resolve_file("hdfs://localhost/t/x.parquet").unwrap().url,
        "hdfs://localhost/t/x.parquet"
    );
    assert_eq!(
        r.resolve_file("hdfs:///t/x.parquet"),
        Err(LocationError::Invalid("invalid URL authority".into()))
    );
    assert_eq!(
        TableRoot::parse("hdfs://LOCALHOST/t")
            .unwrap()
            .resolve_file("hdfs://localhost/t/x.parquet"),
        Err(LocationError::CrossStore)
    );
}

#[test]
fn schemeless_double_slash_paths_are_relative_and_rejected() {
    // No valid scheme, so these are relative paths, and every "://" leaves an empty segment.
    let r = root();
    for bad in [
        "1x://bucket/tables/t1/a",
        "a/b://c",
        "://a",
        "-s3://bucket/x",
        "a b://c",
    ] {
        assert!(
            matches!(r.resolve_file(bad), Err(LocationError::Invalid(_))),
            "{bad:?}"
        );
    }
}

#[test]
fn rejects_control_characters_and_invalid_authorities() {
    for bad in [
        "s3://bucket?x/t",
        "s3://bucket#x/t",
        "s 3://bucket/t",
        "s3://bucket/t/%01",
        "s3://bucket/t/%7F",
        "s3://bucket/t/\u{1f}",
    ] {
        assert!(TableRoot::parse(bad).is_err(), "{bad:?}");
    }
    let r = root();
    for bad in ["a%01b", "a%1Fb", "a%7Fb", "a\u{7f}b", "a\u{1}b"] {
        assert!(r.resolve_file(bad).is_err(), "{bad:?}");
    }
    for i in 0..=31 {
        let path = format!("a%{i:02X}b");
        assert!(r.resolve_file(&path).is_err(), "{path}");
    }
}

#[test]
fn physical_overlap_ignores_the_s3_r2_spelling() {
    use axon_scan_task::location::TableRoot;
    let root = |s: &str| TableRoot::parse(s).unwrap();
    let overlaps = |a: &str, b: &str| root(a).physically_overlaps(&root(b));
    // The same bucket under either spelling, at or below each other.
    assert!(overlaps("s3://b/t/", "r2://b/t/out/"));
    assert!(overlaps("r2://b/t/out/", "s3://b/t/"));
    assert!(overlaps("s3://b/", "r2://b/x/"));
    assert!(overlaps("s3://b/t/", "s3://b/t/"));
    // Decoded segments: `t%20x` is the segment `t x`.
    assert!(overlaps("s3://b/t%20x/", "r2://b/t x/y/"));
    // Siblings, other buckets and other stores do not overlap.
    assert!(!overlaps("s3://b/t/", "r2://b/u/"));
    assert!(!overlaps("s3://b/t/", "r2://c/t/"));
    assert!(!overlaps("s3://b/t/", "gs://b/t/"));
    assert!(!overlaps("s3://b/tt/", "s3://b/t/"));
    assert!(overlaps("file:///a/b/", "file:///a/b/c/"));
    // `contains_root` still compares spellings.
    assert!(!root("s3://b/t/").contains_root(&root("r2://b/t/out/")));
    // Segments below a root.
    let (base, below, same, other) = (
        root("s3://b/x/"),
        root("s3://b/x/_control/y/"),
        root("s3://b/x/"),
        root("s3://b/y/"),
    );
    assert_eq!(
        base.relative_segments(&below),
        Some(&["_control".to_string(), "y".to_string()][..])
    );
    assert_eq!(base.relative_segments(&same), Some(&[][..]));
    assert_eq!(base.relative_segments(&other), None);
}
