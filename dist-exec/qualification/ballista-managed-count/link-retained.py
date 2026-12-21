"""Link only the qualification adapter against the retained stock Ballista target."""
from hashlib import file_digest
from pathlib import Path
import subprocess
import sys

here = Path(__file__).resolve().parent
deps = Path(sys.argv[1]).resolve(strict=True)
output = Path(sys.argv[2]).resolve()
args = ["--edition=2024", "--crate-name=ballista_managed_count",
        "-L", f"dependency={deps}", str(here / "adapter.rs")]
for line in (here / "retained-macos.sha256").read_text().splitlines():
    digest, name = line.split()
    lib = deps / name
    with lib.open("rb") as handle:
        if file_digest(handle, "sha256").hexdigest() != digest:
            raise SystemExit(f"Retained dependency digest mismatch for {name}")
    args.extend(["--extern", f"{name.removeprefix('lib').split('-')[0]}={lib}"])

subprocess.run(["clippy-driver", "+1.95.0", *args, "--emit=metadata", "-Dwarnings",
                "-o", str(output.with_suffix(".rmeta"))], check=True)
subprocess.run(["rustc", "+1.95.0", *args, "-o", str(output)], check=True)
