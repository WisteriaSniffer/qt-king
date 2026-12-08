"""验证密文交付流程；kubectl 和青藤加密模块全部由隔离的本地替身提供。"""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "db_cipher.sh"
NEW_PASSWORD = "FixtureTargetOnly1234"


class CipherFile(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "new.b64"
        self.calls = self.root / "calls"
        self.env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"],
                        CIPHER_FIXTURE_DIR=str(self.root), CIPHER_FIXTURE_UID="uid-fixture",
                        CIPHER_FIXTURE_PLAIN=NEW_PASSWORD)
        (self.root / "snapshot.json").write_text(json.dumps({
            "format": 1, "dbAuth": True, "context": "fixture", "namespace": "qtsa", "namespaceUID": "uid-fixture"}))
        (self.root / "titan_utils.py").write_text(
            "import os\n"
            "def encrypt_string(value, config):\n"
            "    if config != 'test-config': raise ValueError()\n"
            "    return 'synthetic-product-cipher'\n"
            "def decrypt_string(value, config):\n"
            "    if value != 'synthetic-product-cipher': raise ValueError()\n"
            "    return 'different' if os.environ.get('BAD_ROUNDTRIP') else os.environ['CIPHER_FIXTURE_PLAIN']\n")
        fake = self.root / "kubectl"
        fake.write_text("#!" + sys.executable + "\n" + r"""
import base64, os, subprocess, sys
from pathlib import Path
root = Path(os.environ["CIPHER_FIXTURE_DIR"])
args = sys.argv[1:]
if args == ["config", "current-context"]:
    print("fixture")
    sys.exit(0)
prefix = ["--context", "fixture", "--namespace", "qtsa", "--request-timeout=30s"]
assert args[:len(prefix)] == prefix
args = args[len(prefix):]
if args == ["get", "namespace/qtsa", "-o", "jsonpath={.metadata.uid}"]:
    label = "identity"
    print(os.environ["CIPHER_FIXTURE_UID"], end="")
elif args == ["get", "secret/titan-all-secrets", "-o", "jsonpath={.data.pbeconfig}"]:
    label = "product-config"
    print(base64.b64encode(b"test-config").decode(), end="")
elif args[:-1] == ["exec", "-i", "titan-deploy-0", "-c", "titan-deploy", "--", "python3", "-B", "-c"]:
    label = "encrypt-new"
    program = args[-1].replace('"/data/filter_plugins"', repr(str(root)))
    result = subprocess.run([sys.executable, "-B", "-c", program])
    if result.returncode:
        sys.exit(result.returncode)
else:
    sys.exit(70)
with (root / "calls").open("a") as f:
    print(label, file=f)
""")
        fake.chmod(0o700)

    def run_helper(self, snapshot=True, password=NEW_PASSWORD):
        args = ["bash", str(SCRIPT)]
        if snapshot:
            args.extend(("--snapshot", str(self.root)))
        args.append(str(self.out))
        proc = subprocess.run(args, env=dict(self.env, CIPHER_FIXTURE_PLAIN=password),
                              input=((password+"\n")*2).encode(), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertNotIn(password.encode(), proc.stdout)
        self.assertNotIn(b"synthetic-product-cipher", proc.stdout)
        self.assertNotIn(b"test-config", proc.stdout)
        return proc.returncode

    def test_bound_context_and_private_cipher_file(self):
        self.assertEqual(0, self.run_helper())
        self.assertEqual(b"synthetic-product-cipher", base64.b64decode(self.out.read_bytes().strip(), validate=True))
        self.assertEqual(0o600, self.out.stat().st_mode & 0o777)
        calls = sorted(self.calls.read_text().splitlines())
        self.assertEqual(sorted(["identity", "encrypt-new", "product-config"]), calls)
        self.assertNotEqual(0, self.run_helper())
        self.assertEqual(calls, sorted(self.calls.read_text().splitlines()))

    def test_mismatched_namespace_stops_before_any_secret_access(self):
        self.env["CIPHER_FIXTURE_UID"] = "another-namespace"
        self.assertNotEqual(0, self.run_helper())
        self.assertEqual(["identity"], self.calls.read_text().splitlines())
        self.assertFalse(self.out.exists())

    def test_failed_product_roundtrip_writes_no_artifact(self):
        self.env["BAD_ROUNDTRIP"] = "1"
        self.assertNotEqual(0, self.run_helper())
        self.assertFalse(self.out.exists())

    def test_existing_single_argument_invocation(self):
        self.assertEqual(0, self.run_helper(snapshot=False))
        self.assertTrue(self.out.is_file())

    def test_rejects_nul_before_shell_can_discard_it(self):
        padded = b"FixtureTargetOnly\x001234\n" * 2
        proc = subprocess.run(["bash", str(SCRIPT), "--snapshot", str(self.root), str(self.out)], env=self.env,
                              input=padded, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertNotEqual(0, proc.returncode)
        self.assertNotIn(b"FixtureTarget", proc.stdout)
        self.assertEqual(["identity"], self.calls.read_text().splitlines())
        self.assertFalse(self.out.exists())

    def test_accepts_only_characters_the_product_handles_literally(self):
        # 明文会被备份程序不加引号地拼进 sh 命令，并多次经过 Python format
        self.assertEqual(0, self.run_helper(password="Aa1!@#_.-"))
        self.out.unlink()
        self.calls.unlink()
        for unsafe in ("Aa1!@#7", "dollar$sign1", "has space12", "brace{1}xyz", "star*123456", "percent%1234",
                       "quote'123456", "amp&1234567", "back\\slash12", "x" * 65,
                       " " + NEW_PASSWORD, NEW_PASSWORD + " ", "\t" + NEW_PASSWORD, NEW_PASSWORD + "\t"):
            self.assertNotEqual(0, self.run_helper(password=unsafe), unsafe)
            self.assertFalse(self.out.exists())
            self.assertEqual(["identity"], self.calls.read_text().splitlines())    # 拒绝发生在读取加密配置之前
            self.calls.unlink()
