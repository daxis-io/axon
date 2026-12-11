"""Host-side exact-version log selection for a manifest-primed browser reader.

The #165 transport primes every `_delta_log` object listed in the host manifest, and #148
stages every listed object, before either engine knows which log segment the selected version
needs. Given the manifest and the requested version, this keeps the newest checkpoint at or
below that version and the commits after it, up to the version. Sidecars are retained
conservatively because their names need not identify their checkpoint. Data objects pass
through unchanged. Without a checkpoint at or below the version, every commit up to it stays.
"""


def log_version(relative_path):
    name = relative_path.rsplit("/", 1)[-1]
    return int(name[:20])


def select_segment(objects, version):
    checkpoints = sorted(
        {log_version(o["relative_path"]) for o in objects if o["class"] == "checkpoint"}
    )
    base = max((v for v in checkpoints if v <= version), default=-1)
    kept = []
    for o in objects:
        if o["class"] == "checkpoint" and log_version(o["relative_path"]) != base:
            continue
        if o["class"] == "commit" and not base < log_version(o["relative_path"]) <= version:
            continue
        kept.append(o)
    return kept
