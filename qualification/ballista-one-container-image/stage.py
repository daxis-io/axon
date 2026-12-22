"""Stage only the digest-checked release and source inputs for the image."""
import hashlib
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
LOADER = HERE.parent / "ballista-noble-loader"
EXPECTED = HERE.parent / "ballista-width-one-bridge/setup/Expected.json"

PINS = {
    LOADER / "prepare.py": "35922f1830bed045dc7c172e39889087b073085586c11be387389ef045652397",
    LOADER / "pins.py": "b6852fae73ac54a4d0340e86f81181f99d23e60dc46506053fbb87b4f69978d9",
    HERE.parent / "ballista-noble-joined/ca.pem":
        "7f29fe9f39084d6fccaac7c2cf26d336d1414fa66e714c0c59a4ace1d5c3af96",
    EXPECTED.with_name("bindings.json"): "45efc7e1215461f43ee4df6feab329a2734c1a3b877b5f8a2799c666deade0eb",
    EXPECTED: "a3da6ae38584a9b08c428ef81ff0678dfe1e3269758e5c11e561eb2a967c2f1b",
}


def stage(context, download):
    for path, digest in PINS.items():
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"Changed sealed input: {path.name}")
    sys.path.insert(0, str(LOADER))
    import pins
    from prepare import file_pin, unpack_artifact

    file_pin(download / "elf.zip", pins.ZIP)
    unpack_artifact(download)
    context.mkdir()
    (download / "axon-ballista-spike").replace(context / "axon-ballista-spike")
    for source in (HERE / "Dockerfile", HERE / "main.go", HERE / "main_test.go",
                   HERE.parent / "ballista-noble-joined/ca.pem", EXPECTED.with_name("bindings.json")):
        shutil.copyfile(source, context / source.name)
    for path in context.iterdir():
        path.chmod(0o644)
        os.utime(path, (0, 0))


if __name__ == "__main__":
    stage(*map(Path, sys.argv[1:]))
