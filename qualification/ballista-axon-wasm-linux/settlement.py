"""Observe the two specific Worker request promises with a bounded local wait."""
import re
import time


def identity(event):
    query, task, attempt, leaf, sha = (event[k] for k in ("query","task","attempt","leaf","request_sha256"))
    if not (query and task and type(attempt) is int and attempt >= 0
            and leaf in ("wasm-rows-a","wasm-rows-b") and re.fullmatch(r"[0-9a-f]{64}",sha)):
        raise ValueError("malformed Worker request identity")
    return query, task, attempt, leaf, sha


class SettlementTimeout(TimeoutError):
    def __init__(self, observed, missing):
        super().__init__("bounded Worker settlement wait expired")
        self.observed = observed
        self.missing = missing


def observe(read_events, held, after_ms, seconds=5, clock=time.monotonic, pause=time.sleep):
    required = {identity(event) for event in held}
    if len(held)!=2 or len(required)!=2:
        raise ValueError("expected two distinct held request identities")
    deadline = clock() + seconds
    observed = {}
    while clock() < deadline:
        current = {}
        for event in read_events():
            if event["event"] != "leaf-terminal":
                continue
            key = identity(event)
            if key not in required or key in current:
                raise ValueError("foreign or duplicate terminal Worker observation")
            if event["at_ms"] < after_ms:
                raise ValueError("terminal Worker observation precedes release")
            if event["settlement"] not in ("normal_return","exception","other_return"):
                raise ValueError("unrecognized Worker settlement")
            current[key] = event
        if clock() >= deadline:
            break
        observed = current
        if observed.keys() == required:
            return [observed[key] for key in sorted(required)]
        pause(min(.025, max(0, deadline-clock())))
    raise SettlementTimeout(list(observed.values()), sorted(required-observed.keys()))
