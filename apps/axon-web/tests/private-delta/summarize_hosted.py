"""Publish allowlisted evidence from one completed three-engine staging run."""

import hashlib
import json
import math
import re
import sys
from pathlib import Path

ENGINES = ("chromium", "firefox", "webkit")
PHASES = ("connect", "approved", "denied", "recovery", "before-connect", "before")
COUNTERS = ("requests", "requestBodyBytes", "responseBodyBytes")
CASE = "sequential renewal after typed grant expiry"


def require(condition):
    if not condition:
        raise ValueError("Invalid staging receipt")


def allowed(value, choices):
    require(value in choices)
    return value


def number(value):
    require(type(value) is int and value >= 0)
    return value


def digest(value, length=64):
    require(len(value) == length and re.fullmatch(r"[a-f0-9]+", value))
    return value


def ipc(result):
    return {
        "sha256": digest(result["sha256"]),
        "rows": number(result["rows"]),
        "bytes": number(result["bytes"]),
    }


def status_counts(counts):
    # No visible response is different from observing an HTTP status zero times.
    if counts is None:
        return None
    require(isinstance(counts, dict))
    require(all(re.fullmatch(r"[1-5][0-9]{2}", key) for key in counts))
    return {key: number(value) for key, value in counts.items()}


def module_observations(module):
    responses = []
    for row in module["responses"]:
        require(type(row["brotli"]) is bool and 100 <= number(row["status"]) <= 599)
        responses.append(
            {
                "phase": allowed(row["phase"], PHASES),
                "status": row["status"],
                "brotli": row["brotli"],
                "cdnCache": allowed(
                    row["cdnCache"],
                    (None, "HIT", "MISS", "BYPASS", "STALE", "REVALIDATED"),
                ),
            }
        )
    workers = []
    for row in module["workers"]:
        timing = row["timing"]
        if timing is not None:
            duration = timing["durationMs"]
            require(
                type(duration) in (int, float)
                and math.isfinite(duration)
                and duration >= 0
            )
            timing = {
                **{
                    k: number(timing[k]) if k in timing else None
                    for k in ("transferSize", "encodedBodySize", "decodedBodySize")
                },
                "durationMs": duration,
                "deliveryType": allowed(timing["deliveryType"], (None, "cache")),
            }
        workers.append({"phase": allowed(row["phase"], PHASES), "timing": timing})
    return {"responses": responses, "workers": workers}


def engine_summary(r):
    v7, v6 = r["exactReads"]
    require([v7["version"], v6["version"]] == [7, 6])
    renewal = r["renewalApproveDeny"]
    require(renewal["approvedExactRetry"] is True and renewal["denialCase"] == CASE)
    require(re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", r["browserVersion"]))
    layers = {}
    for phase in PHASES:
        layers[phase] = {}
        for layer in ("broker", "storage", "cdn"):
            counts = r["perLayerCosts"][phase][layer]
            layers[phase][layer] = (
                None if counts is None else {k: number(counts[k]) for k in COUNTERS}
            )
    return {
        "version": r["browserVersion"],
        "compilationTiming": allowed(
            r["compilationTiming"],
            ("unavailable: bindgen exposes no isolated compilation interval",),
        ),
        "preflightAnonymousPlanStatus": allowed(
            number(r["anonymousBrokerStatus"]), (401, 403)
        ),
        "browser": {
            "ipc": {
                "v7Approved": ipc(v7["ipc"]),
                "v7Recovery": ipc(renewal["recoveryIpc"]),
                "v6Pinned": ipc(v6["ipc"]),
            },
            "matchedGridRows": {
                "v7Approved": number(v7["gridRowsMatched"]),
                "v6Pinned": number(v6["gridRowsMatched"]),
            },
            "deniedPublishedRows": number(renewal["denied"]["publishedRows"]),
            "deniedIpcMessages": number(renewal["denied"]["ipcMessages"]),
            "deniedHistoryFailures": number(renewal["deniedHistoryFailures"]),
            "staleRowsAfterReconnect": number(r["reconnect"]["staleRows"]),
            "visibleRenewalHttpStatuses": {
                phase: status_counts(renewal["browserResponseStatuses"].get(phase))
                for phase in ("approved", "denied")
            },
            "module": module_observations(r["module"]),
        },
        "brokerCorrelated": {
            "checkedDenialCase": renewal["denialCase"],
            "approvedExactRetry": renewal["approvedExactRetry"],
            "layers": layers,
        },
    }


def summarize(directory, runner_commit, verification_sha256):
    result = {
        "qualification": "hosted-staging-test-broker",
        "authority": "mock_broker",
        "operatorSuppliedRunnerCommit": digest(runner_commit, 40),
        "stagingVerificationSha256": digest(verification_sha256),
        "unexercised": [
            "terminal denial while a prior grant is live",
            "concurrent range reservations",
            "Unity Catalog and Delta Sharing conformance",
        ],
        "evidenceNotes": {
            "brokerCorrelated": "Runner verdict from correlated broker operations: typed expiry on generation one, renewal decision, and exact generation-two range retry on approval. Raw operations are not retained.",
            "visibleRenewalHttpStatuses": "Browser-visible same-origin /v1/ response counts during each renewal phase. A missing observation is null.",
            "storage": "Broker-observed upstream requests and response bodies. For the bodyless S3 reads the adapter supplies zero request-body bytes by construction.",
        },
        "engines": {},
    }
    for engine in ENGINES:
        raw = (directory / (engine + ".json")).read_bytes()
        r = json.loads(raw)
        require(
            r["browser"] == engine
            and r["mode"] == result["qualification"]
            and r["authority"] == result["authority"]
        )
        verification = r["stagingVerification"]
        require(verification["sha256"] == verification_sha256)
        build = r["identity"]
        pins = {
            "appCommit": digest(build["sourceCommit"], 40),
            "manifestSha256": digest(build["manifestSha256"]),
            "moduleWireSha256": digest(build["moduleWireSha256"]),
            "verifiedPaths": number(build["verifiedPaths"]),
            "brokerCommit": digest(verification["stagingCommit"], 40),
            "fixtureRevision": digest(r["fixtureRevision"], 40),
        }
        require(result.setdefault("identity", pins) == pins)
        result["engines"][engine] = {
            "sourceReceiptSha256": hashlib.sha256(raw).hexdigest(),
            **engine_summary(r),
        }
    return result


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(
            "Usage: summarize_hosted.py RECEIPT_DIRECTORY RUNNER_COMMIT VERIFICATION_SHA256"
        )
    try:
        result = summarize(Path(sys.argv[1]), *sys.argv[2:])
        print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    except (OSError, ValueError, KeyError, IndexError, TypeError, OverflowError):
        sys.exit("Incomplete or invalid hosted staging receipts")
