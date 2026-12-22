from io import BytesIO
import json
import os
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


JOINED = runpy.run_path(str(Path(__file__).with_name("prepare.py")))
RETAINED = JOINED["retained"]
PINS = JOINED["pins"]
URL = JOINED["ELF_RELEASE_URL"]
ASSET = JOINED["ELF_RELEASE_ASSET"]


class ReleaseTest(unittest.TestCase):
    def test_pinned_public_asset_is_verified_without_a_token(self):
        body = b"exact bytes"
        pin = len(body), RETAINED.sha(body)
        info = {"id": ASSET, "size": pin[0], "digest": "sha256:" + pin[1], "browser_download_url": URL}
        with (TemporaryDirectory() as tmp, patch.object(PINS, "ZIP", pin),
              patch.object(RETAINED, "small_json", return_value=info) as metadata,
              patch.object(RETAINED, "request", return_value=BytesIO(body)) as download):
            JOINED["release_elf"](Path(tmp))
            self.assertEqual((Path(tmp) / "elf.zip").read_bytes(), body)
        metadata.assert_called_once_with(RETAINED.GITHUB + f"/releases/assets/{ASSET}")
        self.assertEqual(download.call_args.args, (URL,))
        self.assertEqual(set(download.call_args.kwargs), {"redirect_hosts"})
        allow = download.call_args.kwargs["redirect_hosts"]
        self.assertTrue(allow("release-assets.githubusercontent.com"))
        self.assertFalse(allow("github.com"))

    def test_asset_metadata_drift_never_downloads(self):
        info = {"id": ASSET, "size": PINS.ZIP[0], "digest": "sha256:" + PINS.ZIP[1],
                "browser_download_url": URL.replace(".zip", "-replacement.zip")}
        with (TemporaryDirectory() as tmp, patch.object(RETAINED, "small_json", return_value=info),
              patch.object(RETAINED, "request") as download):
            with self.assertRaisesRegex(ValueError, "^ELF_RELEASE_PIN$"):
                JOINED["release_elf"](Path(tmp))
            download.assert_not_called()

    def test_wrong_hash_never_extracts_or_falls_back_to_expiring_artifact(self):
        pin = 4, RETAINED.sha(b"good")
        info = {"id": ASSET, "size": pin[0], "digest": "sha256:" + pin[1], "browser_download_url": URL}
        with (TemporaryDirectory() as tmp, patch.object(PINS, "ZIP", pin),
              patch.dict(os.environ, PREP_ACTIONS_TOKEN="test-not-a-secret"),
              patch.object(RETAINED, "small_json", return_value=info),
              patch.object(RETAINED, "request", side_effect=lambda *args, **kw: BytesIO(b"evil")),
              patch.object(RETAINED, "unpack_artifact") as unpack,
              patch.object(RETAINED, "artifact") as old_source):
            root = Path(tmp)
            with self.assertRaisesRegex(ValueError, "^WRONG_DIGEST$"):
                JOINED["release_elf"](root)
            (root / "elf.zip").unlink()
            self.assertEqual(JOINED["main"](root, root, exact_image=True), 1)
            self.assertEqual(json.loads((root / "prep.json").read_text()), {"status": "fail", "stage": "elf"})
            unpack.assert_not_called()
            old_source.assert_not_called()
