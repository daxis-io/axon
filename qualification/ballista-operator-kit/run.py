"""Single-attempt control flow. Side effects are supplied by an adapter."""

from contextlib import nullcontext
import time

from model import CUTOFF, EXPECTED, FIXTURE, CredentialRejected, IdentityMismatch, Refused, canonical, contains_secret, digest, require, write_private


def no_running_instances(rows):
    if rows is None:
        return True
    return isinstance(rows, list) and all(isinstance(row, dict)
        and isinstance(row.get("status"), dict)
        and row["status"].get("state") in ("stopped", "inactive") for row in rows)


class Attempt:
    def __init__(self, plan, journal, cloud, now=time.time, sleep=time.sleep, secrets=()):
        self.plan = plan
        self.journal = journal
        self.cloud = cloud
        self.now = now
        self.sleep = sleep
        self.secrets = tuple(value for value in secrets if value)

    def evidence(self, name, value):
        raw = canonical(value)
        require(not contains_secret(raw, self.secrets), f"secret-pattern match in {name}")
        write_private(self.journal.dir / (name + ".json"), value)

    def preflight(self, owner):
        details = self.cloud.preflight(owner, self.now())
        self.cloud.image_source()
        baseline = self.cloud.inventory()
        for kind, name in self.plan.resources():
            if kind != "object":
                require(name not in baseline[kind] and self.cloud.identity(kind, name) is None,
                        f"requested {kind} already exists: {name}")
        self.evidence("preflight", {"details": details, "inventory": baseline})
        return baseline

    def own(self, kind, name, payload=None):
        require(self.cloud.identity(kind, name) is None, f"{kind} appeared after preflight: {name}")
        self.journal.intent(kind, name)
        identity = self.cloud.create(kind, name, payload)
        require(isinstance(identity, str) and bool(identity), f"no stable identity received for {kind} {name}")
        self.journal.mark(kind, name, "created", identity)
        observe = (lambda: self.cloud.owned_identity(kind, name, identity)) if kind in {"app", "worker"} \
            else (lambda: self.cloud.identity(kind, name))
        self.wait_identity(kind, name, observe, before=None, after=identity)
        return identity

    def wait_identity(self, kind, name, observe, *, before, after):
        deadline = self.now() + 10
        for _ in range(11):
            observed = observe()
            if observed == after:
                return
            if observed != before:
                raise IdentityMismatch(f"{kind} {name} changed identity; inspect the journal")
            if self.now() >= deadline:
                break
            self.sleep(1)
        raise Refused(f"{kind} {name} did not reach its expected state before the readback deadline")

    def exact(self, kind, name, expected):
        value = self.cloud.identity(kind, name)
        if value != expected:
            raise IdentityMismatch(f"{kind} {name} expected identity {expected}, found {value}")
        return value

    @property
    def stop_name(self):
        return self.plan.names["control"] + "/" + self.plan.stop_key

    def check_bucket(self, bucket):
        entry = self.journal.entry("bucket", bucket)
        require(entry and entry.get("identity") and entry["state"] == "created",
                f"bucket {bucket} has no owned creation receipt")
        self.exact("bucket", bucket, entry["identity"])

    def prepare(self, files, door_secret, leaf_secret):
        names = self.plan.names
        for role in ("control", "tables", "output"):
            self.own("bucket", names[role])
        self.check_bucket(names["control"])
        stop_identity = self.own("object", self.stop_name, self.plan.stop_body)
        require(stop_identity == digest(self.plan.stop_body), "STOP readback mismatch")
        for name in FIXTURE:
            self.check_bucket(names["tables"])
            identity = self.own("object", names["tables"] + "/" + self.plan.fixture_key(name), files["fixture/" + name])
            require(identity == FIXTURE[name]["sha256"], f"fixture readback mismatch: {name}")
        self.own("image", self.plan.image_tag)
        for lane, secrets in (
            ("stop", {}),
            ("leaf", {"LEAF_SHARED_SECRET": leaf_secret}),
            ("door", {"DOOR_SECRET": door_secret, "LEAF_SHARED_SECRET": leaf_secret}),
        ):
            worker_id = self.own("worker", names[lane])
            self.cloud.upload_worker(lane, secrets, worker_id)
        app = self.cloud.application_body()
        app_id = self.own("app", names["app"], app)
        app_ready = self.cloud.ready(app_id, app)
        require(self.cloud.instances(app_id) == [], "new app has unexpected instance history")
        self.evidence("app-ready", app_ready)
        self.journal.event("deployments_and_secrets_finished")

    def stop_proof(self, execution_id, door_secret):
        self.cloud.start_bridge()
        deadline = time.monotonic() + 30
        while True:
            try:
                unused = self.cloud.bridge("GET", execution_id, door_secret)
                break
            except Refused:
                require(time.monotonic() < deadline, "private bridge did not become available")
                self.sleep(0.5)
        missing = (404, {"error": "no_claim"})
        require(unused == missing, "unused execution ID did not return 404 no_claim")
        self.check_bucket(self.plan.names["control"])
        self.exact("object", self.stop_name, digest(self.plan.stop_body))
        require(self.cloud.bridge("POST", execution_id, door_secret) == (503, {"error": "stopped"}),
                "STOP did not refuse the proof request")
        require(self.cloud.bridge("GET", execution_id, door_secret) == missing, "STOP proof made a claim")
        app = self.journal.entry("app", self.plan.names["app"])
        instances = self.cloud.instances(app["identity"])
        require(instances == [], "STOP proof found instance history")
        self.evidence("stop-proof", {"post": [503, {"error": "stopped"}], "claim": None, "instances": instances,
                                     "scan_path": "no claim or Container from which to originate a scan"})
        self.journal.event("stop_proof_passed")

    def query(self, execution_id, door_secret, confirm, arm):
        confirmation = f"REMOVE STOP AND QUERY {self.plan.digest} {execution_id}"
        require(confirm(confirmation) == confirmation, "STOP removal confirmation did not match")
        with self.journal.edit() as record:
            require("stop_proof_passed" in record["events"], "STOP proof missing")
            require("attempt" not in record, "this journal already reserved its only attempt")
            record["attempt"] = {"id": execution_id, "reserved_at": self.now(), "cutoff": self.now() + CUTOFF}
        cut = self.journal.read()["attempt"]["cutoff"]
        arm(cut)
        require(self.now() < cut, "cutoff elapsed before STOP removal")
        self.check_bucket(self.plan.names["control"])
        self.exact("object", self.stop_name, digest(self.plan.stop_body))
        # The journal also authorizes restoring this exact object after a lost delete response.
        self.journal.mark("object", self.stop_name, "temporarily_removed")
        self.cloud.delete("object", self.stop_name, digest(self.plan.stop_body))
        self.wait_identity("object", self.stop_name, lambda: self.cloud.identity("object", self.stop_name),
                           before=digest(self.plan.stop_body), after=None)
        require(self.now() < cut, "cutoff elapsed before the query")
        self.journal.event("query_posting")
        try:
            _, result = self.cloud.bridge("POST", execution_id, door_secret)
        except Refused:
            result = None
        deadline = min(cut, self.now() + 115)
        while (not isinstance(result, dict) or not result.get("shutdown", {}).get("finishedAt")) and self.now() < deadline:
            self.sleep(1)
            try:
                _, reply = self.cloud.bridge("GET", execution_id, door_secret)
                if reply.get("id") == execution_id:
                    result = reply
            except Refused:
                pass
        return result if isinstance(result, dict) and result.get("id") == execution_id else None

    def restore_stop(self):
        entry = self.journal.entry("object", self.stop_name)
        if not entry or entry["state"] in ("deleted", "intent"):
            return
        self.check_bucket(self.plan.names["control"])
        existing = self.cloud.identity("object", self.stop_name)
        if existing is None and entry["state"] == "temporarily_removed":
            self.cloud.create("object", self.stop_name, self.plan.stop_body)
        elif existing != entry["identity"]:
            raise IdentityMismatch(f"STOP {self.stop_name} changed; inspect manually")
        self.wait_identity("object", self.stop_name, lambda: self.cloud.identity("object", self.stop_name),
                           before=None, after=entry["identity"])
        if entry["state"] == "temporarily_removed":
            with self.journal.edit() as record:
                current = record["resources"]["object:" + self.stop_name]
                if current["state"] == "temporarily_removed":
                    current["state"] = "created"

    def remove(self, kind, name):
        entry = self.journal.entry(kind, name)
        if not entry or entry["state"] == "deleted":
            return
        identity = entry.get("identity")
        observe = (lambda: self.cloud.owned_identity(kind, name, identity)) if identity and kind in {"app", "worker"} \
            else (lambda: self.cloud.identity(kind, name))
        observed = observe()
        if observed is not None:
            if not identity or observed != identity:
                raise IdentityMismatch(f"ownership unconfirmed for {kind} {name}; inspect the journal")
            if kind == "object":
                self.check_bucket(name.split("/", 1)[0])
            self.cloud.delete(kind, name, identity)
            self.wait_identity(kind, name, observe, before=identity, after=None)
        if kind == "app" and identity:
            require(no_running_instances(self.cloud.instances(identity)),
                    "instances still reported after app deletion")
        self.journal.mark(kind, name, "deleted")

    def cutoff_complete(self):
        record = self.journal.read()
        if record.get("cutoff_cancelled") is True:
            return True
        resources = record["resources"]
        app = resources.get("app:" + self.plan.names["app"], {})
        door = resources.get("worker:" + self.plan.names["door"], {})
        # remove() records the app as deleted only after its instances are clear.
        return all(row.get("identity") and row["state"] == "deleted" for row in (app, door))

    def cleanup(self, cutoff=False):
        errors = []
        rejected = False

        def step(label, action):
            nonlocal rejected
            try:
                action()
                return True
            except CredentialRejected as error:
                rejected = True
                errors.append(str(error))
            except Refused as error:
                errors.append(str(error))
            except Exception:
                errors.append(f"{label} failed; inspect the journal and dashboard")
            return False

        app_name = self.plan.names["app"]
        door_name = self.plan.names["door"]
        if not cutoff:
            step("Restore STOP", self.restore_stop)
        app_deleted = step("Delete Container app", lambda: self.remove("app", app_name))
        if cutoff:
            step("Restore STOP", self.restore_stop)
        door_deleted = False
        if app_deleted:
            door_deleted = step("Delete door Worker", lambda: self.remove("worker", door_name))
        else:
            errors.append(f"Door {door_name} retained to preserve its alarm until app and instances are gone")

        if not cutoff:
            # Keep dependent resources available if any of the shutdown steps failed.
            if not errors:
                for kind, name in self.plan.deletion()[2:]:
                    if not step(f"Delete {kind} {name}", lambda: self.remove(kind, name)):
                        break
            return self.leftovers(errors)

        def verify_instances():
            app = self.journal.entry("app", app_name)
            if app and app.get("identity"):
                require(no_running_instances(self.cloud.instances(app["identity"])),
                        "instances still reported after cutoff deletions")

        instances_clear = step("Verify Container instances", verify_instances)
        result = self.leftovers(errors, save=False)
        result.update(cutoff_verified=not errors, cost_verified=app_deleted and door_deleted and instances_clear,
                      token_rejected=rejected)
        try:
            self.evidence("cutoff", result)
        except (OSError, Refused):
            result["errors"].append("cutoff receipt could not be saved")
            result["cutoff_verified"] = False
        return result

    def leftovers(self, errors, *, save=True):
        pending = self.journal.pending()
        result = {
            "errors": errors,
            "pending": pending,
            "manual": [
                f"Inspect {item['kind']} {item['name']} in account {self.plan.account}; "
                f"only remove it after proving journal identity {item.get('identity', '(not confirmed)')}"
                for item in pending
            ],
        }
        if save:
            self.evidence("teardown", result)
        return result

    def verify(self):
        before = self.journal.read().get("baseline")
        after = self.cloud.inventory()
        pending = self.journal.pending()
        diff = {}
        for kind, values in after.items():
            original = (before or {}).get(kind, {})
            if original != values:
                diff[kind] = {"added_or_changed": {k: v for k, v in values.items() if original.get(k) != v},
                              "missing_or_changed": {k: v for k, v in original.items() if values.get(k) != v}}
        manual = [f"Inspect exact {kind} {name} in account {self.plan.account}; verify identity {value}"
                  for kind, difference in diff.items() for name, value in difference["added_or_changed"].items()]
        result = {"verified": before is not None and not pending and not diff, "inventory": after,
                  "inventory_diff": diff, "pending": pending, "manual": manual}
        self.evidence("verify", result)
        return result


def classify(record, verified):
    typed = record is not None and record.get("answer", {}).get("ok") is True and canonical(
        record["answer"].get("output")) == canonical(EXPECTED["output"])
    scans = record.get("scans", []) if record is not None else []
    scan_pass = (len(scans) == 2 and {item["partition"] for item in scans} == {0, 1}
                 and all((entry := item.get("receipt", {})).get("ok") is True
                         and entry.get("status") == 200
                         and entry.get("r2Gets") == len(EXPECTED["partitions"][item["partition"]]["reads"])
                         and type(entry.get("leafMs")) is int and type(entry.get("handlerMs")) is int
                         and entry["handlerMs"] >= entry["leafMs"] >= 0
                         for item in scans))
    has_start = isinstance(record, dict) and all(type(record.get(k)) is int for k in (
        "claimedAt", "startAt", "queryAt", "savedAt"))
    one_start = has_start and record["claimedAt"] <= record["startAt"] <= record["queryAt"] <= record["savedAt"] \
        and record["savedAt"] - record["queryAt"] <= 41000
    query_pass = typed and scan_pass and one_start
    stop = record.get("shutdown", {}) if record else {}
    exit_info = record.get("exit", {}) if record else {}
    clean = (stop.get("by") == "door" and stop.get("asked") is True and type(stop.get("finishedAt")) is int
             and type(exit_info.get("code")) is int and exit_info["code"] == 0 and exit_info.get("forced") is False)
    return {"query": "passed" if query_pass else "failed",
            "shutdown": "clean" if clean else "not clean", "teardown": "verified" if verified else "not verified",
            "pass": bool(query_pass and clean and verified)}


def collect_evidence(attempt, record, started):
    values = {}
    missing = []
    app = attempt.journal.entry("app", attempt.plan.names["app"])
    for name, getter in (
        ("instances", lambda: attempt.cloud.instances(app["identity"])),
        ("usage", attempt.cloud.usage),
        ("inventory", attempt.cloud.inventory),
        ("process_events", lambda: attempt.cloud.process_events(started, attempt.now())),
    ):
        try:
            if name == "instances" and not app:
                missing.append(name)
                continue
            value = getter()
            if value is not None and (name != "process_events" or value):
                values[name] = value
            else:
                missing.append(name)
        except Refused:
            missing.append(name)
    if record is None:
        missing.extend(["saved_answer", "scan_receipts", "process_exit"])
    else:
        if "answer" not in record:
            missing.append("saved_answer")
        if len([scan for scan in record.get("scans", []) if scan.get("receipt")]) != 2:
            missing.append("scan_receipts")
        if "exit" not in record:
            missing.append("process_exit")
    bundle = {"run": attempt.journal.read(), "door": record, "evidence": values, "missing": missing}
    attempt.evidence("before-delete", bundle)
    return bundle


def execute(attempt, files, owner, door_secret, leaf_secret, confirm, arm, protect_cleanup=nullcontext):
    started = attempt.now()
    baseline = attempt.preflight(owner)
    with attempt.journal.edit() as run:
        require("baseline" not in run, "a run has already started in this directory")
        run["baseline"] = baseline
    record = None
    errors = []
    execution_id = "attempt-" + attempt.plan.data["run_id"]
    try:
        attempt.prepare(files, door_secret, leaf_secret)
        attempt.stop_proof(execution_id, door_secret)
        record = attempt.query(execution_id, door_secret, confirm, arm)
    except Refused as error:
        errors.append(str(error))
    except KeyboardInterrupt:
        errors.append("operator interrupted the run")
    except Exception:
        errors.append("unexpected failure; raw error withheld")
    finally:
        with protect_cleanup():
            try:
                bundle = collect_evidence(attempt, record, started)
            except Exception:
                bundle = {"missing": ["before-delete evidence unavailable"]}
            try:
                attempt.cloud.close_bridge()
            except Exception:
                errors.append("private bridge cleanup failed; inspect its local process")
            try:
                teardown = attempt.cleanup()
            except Exception:
                teardown = attempt.leftovers(["cleanup interrupted; inspect exact journal identities"])
            try:
                check = attempt.verify()
            except Exception:
                check = {"verified": False, "pending": attempt.journal.pending(), "manual": teardown["manual"]}
            result = classify(record, check["verified"] and not teardown["errors"])
            result.update(errors=errors + teardown["errors"], missing=bundle["missing"],
                          manual=list(dict.fromkeys(teardown["manual"] + check["manual"])))
            if result["errors"]:
                result["pass"] = False
            attempt.evidence("verdict", result)
    return result
