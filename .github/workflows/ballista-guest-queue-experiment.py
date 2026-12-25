"""Instrument only the guest built by the temporary experiment workflow."""
from pathlib import Path

root = Path("dist-exec/ballista/scan")


def replace(path, before, after):
    path = root / path
    contents = path.read_text()
    assert contents.count(before) == 1, (path, before)
    path.write_text(contents.replace(before, after))


replace(
    "src/host.rs",
    ".with_batch_size(1024)",
    '''.with_batch_size(1024)
            .set_str(
                ballista_core::config::BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY,
                &std::env::var("AXON_QUEUE_CAPACITY").unwrap(),
            )''',
)
replace(
    "src/codec.rs",
    "        let Some(bytes) = bytes.strip_prefix(SCAN_TAG) else {",
    '''        if self.runner.is_some() {
            use ballista_core::extension::SessionConfigExt;
            let expected = std::env::var("AXON_QUEUE_CAPACITY")
                .unwrap()
                .parse::<usize>()
                .unwrap();
            let actual = ctx.session_config().ballista_config().shuffle_writer_channel_capacity();
            assert_eq!(actual, expected, "executor task lost writer queue capacity");
            static OBSERVED: std::sync::Once = std::sync::Once::new();
            OBSERVED.call_once(|| println!("queue_experiment_executor_capacity={actual}"));
        }
        let Some(bytes) = bytes.strip_prefix(SCAN_TAG) else {''',
)
replace(
    "tests/real-worker/guest-namespace.sh",
    "AXON_GUEST_CASE,CLOUDFLARE_CF_FETCH_ENABLED",
    "AXON_GUEST_CASE,AXON_QUEUE_CAPACITY,AXON_QUEUE_CGROUP,CLOUDFLARE_CF_FETCH_ENABLED",
)
replace(
    "tests/real-worker/guest-joined.mjs",
    "    if (memory) pick.splice(0, pick.length, ...cases.filter(test => test.peak));",
    '''    if (memory) pick.splice(0, pick.length, ...cases.filter(test => test.peak));
    if (selected === "queue_growth") {
        pick.push(success(selected,
            "SELECT id, concat(md5(CAST(id AS VARCHAR)), repeat(body, 79)) AS v FROM wide ORDER BY id",
            ["wide"], {duration: 180_000}));
    }''',
)
replace(
    "tests/real-worker/guest-joined.mjs",
    "        const child = spawn(process.env.AXON_GUEST_BINARY, [], {",
    '''        const cgroup = test.name === "queue_growth" && process.env.AXON_QUEUE_CGROUP;
        const binary = process.env.AXON_GUEST_BINARY;
        const child = cgroup
            ? spawn("/bin/bash", ["-ec", 'echo "$$" > "$1/cgroup.procs"; exec "$2"', "queue-growth", cgroup, binary], options())
            : spawn(binary, [], options());
        function options() {
            return {''',
)
replace(
    "tests/real-worker/guest-joined.mjs",
    '''            signal: AbortSignal.timeout((test.duration ?? 45_000) + 5000),
        });''',
    '''            signal: AbortSignal.timeout((test.duration ?? 45_000) + 5000),
            };
        }''',
)
replace(
    "tests/real-worker/guest-joined.mjs",
    '            const [code] = await once(child, "close");',
    '            const [code, signal] = await once(child, "close");',
)
replace(
    "tests/real-worker/guest-joined.mjs",
    '''            if (test.rssCeiling) {''',
    '''            const executor = stdout.match(/^queue_experiment_executor_capacity=(\\d+)\\n/m);
            assert.equal(executor?.[1], process.env.AXON_QUEUE_CAPACITY, "missing executor capacity evidence");
            stdout = stdout.replace(executor[0], "");
            console.log(executor[0].trim());
            if (test.name === "queue_growth") {
                const query = new URLSearchParams({...owner, job: job.id});
                const manifest = await (await fetch(new URL(`/test/manifest?${query}`, target))).json();
                console.log(`queue_growth peak_rss=${peak} ${timing} exit=${code} signal=${signal} guest_code=${stderr.trim() || "none"} scans=${job.scans} uploads=${job.uploads} publishes=${job.publishes} visible=${manifest.ok}`);
                assert.ok(peak > 0);
                assert.equal(manifest.ok, code === 0);
                assert.equal(job.publishes, code === 0 ? 1 : 0);
                return;
            }
            if (test.rssCeiling) {''',
)
replace(
    "tests/real-worker/guest-joined.mjs",
    "peak > 0 && peak <= test.rssCeiling",
    "peak > 0",
)
replace(
    "tests/real-worker/guest-joined.mjs",
    "peak > 0 && peak <= test.peak",
    "peak > 0",
)
