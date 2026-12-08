"""口令处理的本地回归。隐藏输入和加密助手都被替换，只在临时目录里读写。"""
import contextlib
import importlib.util
import io
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

script = Path(__file__).resolve().parents[1] / "scripts" / "qtcred.py"
spec = importlib.util.spec_from_file_location("qtcred", str(script))
cred = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cred)
TRICKY = ['Zx9!Kp@7mN', 'has#hash and space', 'quote"back\\slash', "single'quote$dollar", "尾部斜杠\\"]


class Credentials(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.addCleanup(patch.stopall)

    def cli(self, *args, typed=()):
        answers = iter(typed)
        with patch.object(sys, "argv", [str(script)] + [str(a) for a in args]), \
                patch.object(cred.getpass, "getpass", side_effect=lambda prompt: next(answers)), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            cred.main()
        return out.getvalue()

    def test_cnf_is_private_escaped_and_never_echoed(self):
        for i, secret in enumerate(TRICKY):
            path = self.base / "c{}.cnf".format(i)
            out = self.cli("cnf", path, "--user", "qt_app@csqt#tgbs", "--host", "db.example", "--port", "2883",
                           typed=(secret, secret))
            self.assertNotIn(secret, out)
            self.assertEqual(0o600, path.stat().st_mode & 0o777)
            self.assertEqual(secret, cred.read_password(path))                 # 写入和读出互逆
            self.assertIn('user="qt_app@csqt#tgbs"\n', path.read_text())      # # 在引号内，不会被当成注释

    @unittest.skipUnless(shutil.which("my_print_defaults"), "本机没有 my_print_defaults")
    def test_real_option_file_parser_reads_back_the_same_values(self):
        for i, secret in enumerate(TRICKY):
            path = self.base / "m{}.cnf".format(i)
            self.cli("cnf", path, "--user", "qt_app@csqt#tgbs", typed=(secret, secret))
            shown = subprocess.run(["my_print_defaults", "--defaults-file=" + str(path), "--show", "client"],
                                   stdout=subprocess.PIPE).stdout.decode("utf-8").splitlines()
            parsed = dict(line[2:].split("=", 1) for line in shown)
            self.assertEqual((secret, "qt_app@csqt#tgbs"), (parsed["password"], parsed["user"]))

    def test_cnf_refuses_mismatch_empty_and_overwrite(self):
        path = self.base / "x.cnf"
        with self.assertRaisesRegex(ValueError, "不一致"):
            self.cli("cnf", path, typed=("one", "two"))
        with self.assertRaisesRegex(ValueError, "不能为空"):
            self.cli("cnf", path, typed=("", ""))
        self.assertFalse(path.exists())
        self.cli("cnf", path, typed=("first", "first"))
        with self.assertRaises(FileExistsError):
            self.cli("cnf", path, typed=("second", "second"))
        self.assertEqual("first", cred.read_password(path))

    def test_read_password_handles_handwritten_files(self):
        path = self.base / "h.cnf"
        path.touch(mode=0o600)
        path.write_text('[mysql]\npassword=other\n[client]\nhost=h\npassword = "Ab!c@d#e"\n')
        self.assertEqual("Ab!c@d#e", cred.read_password(path))
        path.write_text("[client]\npassword=Ab!c@d3e\n")
        self.assertEqual("Ab!c@d3e", cred.read_password(path))
        for bad in ("[client]\npassword=a#b\n", "[client]\nuser=u\n", "[client]\npassword=a\npassword=b\n"):
            path.write_text(bad)
            with self.assertRaises(ValueError):
                cred.read_password(path)
        path.write_text("[client]\npassword=plain\n")
        path.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "仅属主可读"):
            cred.read_password(path)

    def test_cipher_passes_password_on_stdin_only(self):
        path = self.base / "app.cnf"
        self.cli("cnf", path, typed=("Zx9!Kp@7mN", "Zx9!Kp@7mN"))
        calls = []

        def fake(args, **kwargs):
            calls.append((args, kwargs.get("input")))
            return subprocess.CompletedProcess(args, self.code)
        self.code = 0
        with patch.object(cred.subprocess, "run", side_effect=fake):
            self.cli("cipher", self.base / "out.b64", "--cnf", path, "--snapshot", self.base / "bk")
            self.code = 1
            with self.assertRaisesRegex(ValueError, "未生成密文"):
                self.cli("cipher", self.base / "out.b64", "--cnf", path)
        args, data = calls[0]
        self.assertEqual(["bash", str(cred.HELPER), "--snapshot", str(self.base / "bk"), str(self.base / "out.b64")], args)
        self.assertEqual(b"Zx9!Kp@7mN\nZx9!Kp@7mN\n", data)
        self.assertNotIn("--snapshot", calls[1][0])
        self.assertFalse(any("Kp@7" in part for call in calls for part in call[0]))

    def test_app_password_rejects_original_whitespace_even_in_private_cnf(self):
        for i, secret in enumerate((" Abcd!123", "Abcd!123 ", "\tAbcd!123", "Abcd!123\t")):
            path = self.base / str(i)
            self.cli("cnf", path, typed=(secret, secret))
            self.assertEqual(secret, cred.read_password(path))
            with patch.object(cred.subprocess, "run") as helper, self.assertRaisesRegex(ValueError, "原始输入"):
                self.cli("cipher", self.base / "cipher", "--cnf", path)
            helper.assert_not_called()


if __name__ == "__main__":
    unittest.main()
