"""No-build controls for the exact trigger/checkout and Worker evidence checker."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from proof_identity import binding, verify, verify_receipt
from settlement import SettlementTimeout, observe

ROOT=Path(__file__).resolve().parent


class ReviewPin(unittest.TestCase):
    def test_workflow_uses_event_head_and_full_label(self):
        workflow=(ROOT.parents[1]/".github/workflows/ballista-axon-wasm-linux.yml").read_text()
        self.assertIn("github.event.label.name == format('baw-{0}', github.event.pull_request.head.sha)",workflow)
        self.assertIn("ref: ${{ github.event.pull_request.head.sha }}",workflow)
        self.assertIn('check-review-head.sh "$EXPECT_HEAD" "$REVIEW_LABEL"',workflow)

    def test_label_checkout_and_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            repo=Path(directory)
            script=repo/"check-review-head.sh"
            shutil.copy(ROOT/script.name,script)
            def git(*args):
                return subprocess.check_output(["git","-C",directory,"-c","user.name=Fixture",
                    "-c","user.email=fixture@example.invalid","-c","commit.gpgsign=false",*args],text=True).strip()
            git("init","-q")
            git("add",script.name)
            git("commit","-qm","previous")
            stale=git("rev-parse","HEAD")
            git("commit","-qm","reviewed","--allow-empty")
            head=git("rev-parse","HEAD")
            def check(sha,label):
                return subprocess.run(["bash",script,sha,label],capture_output=True,text=True)
            self.assertNotEqual(check(head,"baw-"+stale).returncode,0)
            self.assertNotEqual(check(stale,"baw-"+stale).returncode,0)
            self.assertNotEqual(check(head,"BAW-"+head).returncode,0)
            self.assertNotEqual(check(head,"baw-"+head[:8]).returncode,0)
            self.assertEqual(check(head,"baw-"+head).stdout.strip(),head)
            binary=repo/"fake-executable"
            binary.write_bytes(b"stub ELF bytes")
            pinned=binding(binary,head,"baw-"+head)
            proof=repo/"proof.json"
            proof.write_text(json.dumps(pinned))
            self.assertEqual(verify(proof,binary,head,"baw-"+head),pinned)
            receipt=repo/"receipt.json"
            receipt.write_text(json.dumps({"build_identity":pinned,"adapter_sha256":pinned["executable_sha256"]}))
            verify_receipt(receipt,binary,head,"baw-"+head)
            with self.assertRaises(ValueError):
                verify_receipt(receipt,binary,stale,"baw-"+stale)
            binary.write_bytes(b"wrong bytes")
            with self.assertRaises(ValueError):
                verify(proof,binary,head,"baw-"+head)


class Settlements(unittest.TestCase):
    def setUp(self):
        self.held=[{"event":"range-ready","query":"job","task":str(i),"attempt":0,
                    "leaf":leaf,"request_sha256":str(i)*64}
                   for i,leaf in enumerate(("wasm-rows-a","wasm-rows-b"))]
        self.done=[{**row,"event":"leaf-terminal","at_ms":101,"settlement":kind}
                   for row,kind in zip(self.held,("normal_return","exception"),strict=True)]
        self.t=0

    def inspect(self, source):
        def pause(interval):
            self.t+=interval
        return observe(source,self.held,100,seconds=.1,clock=lambda:self.t,pause=pause)

    def test_two_returns_need_no_worker_success_or_range_returned(self):
        self.assertEqual(self.inspect(lambda:self.done),self.done)

    def test_missing_or_late_settlement_fails_with_partial_observation(self):
        with self.assertRaises(SettlementTimeout) as error:
            self.inspect(lambda:self.done[:1])
        self.assertEqual(error.exception.observed,self.done[:1])
        self.assertEqual(len(error.exception.missing),1)
        self.t=0
        def late():
            self.t=.2
            return self.done
        with self.assertRaises(SettlementTimeout):
            self.inspect(late)

    def test_replaced_attempt_wrong_leaf_digest_duplicate_and_early_terminal_fail(self):
        for change in ({"attempt":1},{"leaf":"wasm-rows-a"},{"request_sha256":"f"*64},{"at_ms":99}):
            with self.assertRaises(ValueError):
                self.inspect(lambda:[self.done[0],{**self.done[1],**change}])
        with self.assertRaises(ValueError):
            self.inspect(lambda:[self.done[0],self.done[0]])


if __name__=="__main__":
    unittest.main()
