"""导数流程的本地回归。运行器被替换，所有数据均在临时目录中。"""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

script = Path(__file__).resolve().parents[1] / "scripts" / "obfull.py"
spec = importlib.util.spec_from_file_location("obfull", str(script))
full = importlib.util.module_from_spec(spec)
spec.loader.exec_module(full)


class FullMigration(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.work = self.base / "transfer"
        self.schemas = self.base / "schemas.txt"
        self.dbs = ["qt_patrol", "agent_monitor_db", "business_db"]
        self.schemas.write_text("\n".join(self.dbs) + "\n")
        self.cnf = self.base / "cnf"
        self.cnf.touch(mode=0o600)
        self.tool = self.base / "tool"
        self.tool.touch(mode=0o700)
        self.calls = []
        self.occupied = ""
        self.fail_on = None
        self.umask = os.umask(0o077)
        self.addCleanup(os.umask, self.umask)
        env = {"EE_CLIENT_CNF":str(self.cnf), "EE_VERSION":"4.2.5.0"}
        for side in ("CE", "EE"):
            env.update({side+"_TOOL":str(self.tool), side+"_HOST":side.lower()+".example",
                        side+"_PORT":"2883", side+"_USER":"migration", side+"_TENANT":side.lower()+"tenant",
                        side+"_CLUSTER":""})
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, env).start()
        patch.object(full.subprocess, "run", side_effect=self.run_fake).start()

    def run_fake(self, args, **kwargs):
        self.calls.append(args)
        self.assertNotIn("-p", args)
        db = args[args.index("-D")+1]
        if args[0] == "mysql":
            self.assertIn("information_schema.TABLES", args[-1])
            fields = [db, "4.2.5.0", "eetenant", "1" if self.occupied==db else "0", "0", "0"]
            return subprocess.CompletedProcess(args, 0, stdout=("\t".join(fields)+"\n").encode())
        self.assertIn("--no-sys", args)
        self.assertEqual(args[args.index("--table")+1], "*")
        fmt = "ddl" if "--ddl" in args else "csv"
        if args[args.index("-h")+1] == "ce.example":
            (Path(args[args.index("-f")+1]) / ("table."+fmt)).write_text(db+" "+fmt)
        elif fmt == "csv":
            self.assertEqual("0", args[args.index("--max-errors")+1])
            self.assertEqual("0", args[args.index("--max-discards")+1])
        return subprocess.CompletedProcess(args, 5 if (db, fmt) == self.fail_on else 0)

    def cli(self, action, *flags):
        args = [str(script), action, "--schemas", str(self.schemas), "--expected-count", str(len(self.dbs)),
                "--work", str(self.work)] + list(flags)
        with patch.object(sys, "argv", args), contextlib.redirect_stdout(io.StringIO()):
            full.main()

    def export(self):
        self.cli("export", "--execute", "--source-fenced")

    def load(self):
        self.cli("import", "--execute", "--export-reviewed")

    def test_dry_run_and_authorization_flags(self):
        self.cli("export")
        self.cli("import")
        with self.assertRaisesRegex(ValueError, "排空"):
            self.cli("export", "--execute")
        with self.assertRaisesRegex(ValueError, "核对完整"):
            self.cli("import", "--execute")
        self.assertFalse(self.work.exists())
        self.assertEqual([], self.calls)

    def test_separate_all_prechecks_schema_before_csv_and_no_replay(self):
        self.export()
        manifest = json.loads((self.work / "export.json").read_text())
        self.assertEqual(6,len(manifest["files"]))
        self.calls.clear()
        self.load()
        self.assertEqual(["mysql"] * 3, [c[0] for c in self.calls[:3]])
        self.assertTrue(all("--ddl" in c for c in self.calls[3:6]))
        self.assertTrue(all("--csv" in c for c in self.calls[6:]))
        self.calls.clear()
        with self.assertRaises(FileExistsError):
            self.load()
        self.assertFalse(any(c[0] != "mysql" for c in self.calls))

    def test_target_nonempty_source_route_tamper(self):
        self.export()
        self.calls.clear()
        self.occupied = self.dbs[-1]
        with self.assertRaisesRegex(ValueError, "空库"):
            self.load()
        self.assertEqual(3, len(self.calls))
        self.assertTrue(all(c[0]=="mysql" for c in self.calls))
        self.calls.clear()
        with patch.dict(os.environ, {"EE_HOST":"ce.example", "EE_TENANT":"cetenant"}):
            with self.assertRaisesRegex(ValueError, "源路由"):
                self.load()
        p = next((self.work / "dump").rglob("*.csv"))
        p.write_text("changed")
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            self.load()
        self.assertEqual([], self.calls)

    def test_failed_export_and_failed_import(self):
        self.fail_on = (self.dbs[1], "csv")
        with self.assertRaises(ValueError):
            self.export()
        self.assertFalse((self.work / "export.json").exists())
        self.work = self.base / "next"
        self.fail_on = None
        self.export()
        self.fail_on = (self.dbs[1], "ddl")
        with self.assertRaises(ValueError):
            self.load()
        self.assertTrue((self.work / "import-logs").is_dir())
        with self.assertRaises(FileExistsError):
            self.load()

    def test_manifest_rejects_system_missing_or_duplicate_schemas(self):
        for names in (self.dbs + ["sys"], self.dbs + ["QT_PATROL"], self.dbs[:1], self.dbs + ["../path"]):
            self.schemas.write_text("\n".join(names))
            with self.assertRaises(ValueError):
                self.cli("export")
        self.assertEqual([], self.calls)
