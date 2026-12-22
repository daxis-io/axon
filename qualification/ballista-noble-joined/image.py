"""Root-side materialization from the established pinned Noble/ELF verifier."""
import json
from pathlib import Path
import sys

from noble_profile import verify_ca

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ballista-noble-loader"))
import package_image
import pins
from prepare import file_pin, require, verify_materials
from rootfs import materialize

stage = Path(sys.argv[1])
ca_digest = verify_ca(stage / "input/ca.pem")
verify_materials(stage / "prep")
layout = stage / "oci"
base, = json.loads((stage / "prep/manifest.json").read_bytes())["layers"]
receipt = package_image.verify(layout, base)
root = stage / "root"
materialize(package_image.blob_path(layout, base), root)
package_image.place_elf(layout, root, receipt)
lock = json.loads((Path(package_image.__file__).parent / "noble-library-lock.json").read_bytes())
require(lock["manifest"] == "sha256:" + pins.MANIFEST[1], "WRONG_LIBRARY_LOCK")
for item in lock["resolved_libraries"].values():
    file_pin(root / item["canonical_path"].lstrip("/"), (item["size"], item["digest"][7:]))
st = root.stat()
(stage / "report/native-root.json").write_text(json.dumps({
    "root_identity": f"{st.st_dev}:{st.st_ino}",
    "image_manifest_digest": receipt["manifest"]["digest"],
    "elf_sha256": receipt["elf_sha256"],
    "ca_sha256": ca_digest,
}, sort_keys=True) + "\n")
