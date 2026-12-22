from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from noble_profile import ELF, identities, native_args


class TestProfile(unittest.TestCase):
    def test_no_host_elf_or_scratch_arguments(self):
        command = native_args(Path("/image"), ["executor", "1", "ax-e1", "2", "3", "4",
                                                 "/host/scratch", "/host/bindings.json"])
        self.assertEqual(command[:3], ["/usr/sbin/chroot", "/image", "/usr/bin/setpriv"])
        self.assertEqual(command[-9:], [ELF, "executor", "1", "ax-e1", "2", "3", "4",
                                       "/tmp/executor", "/mnt/bindings.json"])
        self.assertNotIn("/host/scratch", command)
        with self.assertRaises(AssertionError):
            native_args(Path("/image"), ["arbitrary"])

    def test_all_roles_must_attest_the_same_actual_root(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            st = root.stat()
            key = f"{st.st_dev}:{st.st_ino}"
            for file, role in (("self_check", "self-check"), ("scheduler", "scheduler"),
                               ("executor", "executor"), ("query", "client")):
                (root / (file + ".log")).write_text(f"noble_native {key} {role}\n")
            self.assertEqual(len(identities(root, root)), 4)
            (root / "query.log").write_text("noble_native 0:0 client\n")
            with self.assertRaises(AssertionError):
                identities(root, root)


if __name__ == "__main__":
    unittest.main(verbosity=2)
