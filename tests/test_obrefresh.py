"""定时刷新的本地回归。kubectl、mysql 和导数工具都被替换，数据只在临时目录和内存里。"""
import contextlib
import argparse
import importlib.util
import io
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

script = Path(__file__).resolve().parents[1] / "scripts" / "obrefresh.py"
spec = importlib.util.spec_from_file_location("obrefresh", str(script))
refresh = importlib.util.module_from_spec(spec)
spec.loader.exec_module(refresh)
REAL_RUN = subprocess.run

CE_ID = ("4.2.0.0", "5.7.25-OceanBase_CE-v4.2.0.0", "qt")
EE_ID = ("4.2.5.7", "5.7.25-OceanBase-v4.2.5.7", "csqt")


class Refresh(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.root = self.base / "work"
        self.root.mkdir()
        self.dbs = ["qt_patrol", "agent_monitor_db", "business_db"]
        self.schemas = self.base / "schemas.txt"
        self.schemas.write_text("\n".join(self.dbs) + "\n")
        cnf, tool = self.base / "cnf", self.base / "tool"
        cnf.touch(mode=0o600)
        tool.touch(mode=0o700)
        self.tool = str(tool)
        self.rows = {
            "ce": {"qt_patrol": {"queue_infos": 250, "settings": 12}, "agent_monitor_db": {"agent_monitor": 0},
                   "business_db": {"t_rule": 5000, "t_agent": 223}},
            # 上一次留下的旧副本，含 CE 已经没有的表
            "ee": {"qt_patrol": {"settings": 9, "gone": 1}, "agent_monitor_db": {}, "business_db": {"t_rule": 4000}}}
        self.identity = {"ce": CE_ID, "ee": EE_ID}
        self.endpoint = "ob-svc:2881"
        self.sessions, self.events = [], []
        self.fail_on = self.lose = self.on_export = None
        self.stats_broken = False
        self.moving, self.loss, self.content_error = True, 1, False     # content_error: True 全部表，或一个表名
        self.columns = {end: "id\tint\npayload\tvarbinary(512)\n" for end in ("ce", "ee")}
        self.totals = {"ce": "3\t1.5\t0.1\t0.9\n", "ee": "3\t1.5\t0.1\t0.9\n"}
        self.dumped = {}
        env = {"CE_HOST": "ce.example", "CE_PORT": "2881", "CE_USER": "root", "CE_TENANT": "qt", "CE_CLUSTER": "",
               "CE_VERSION": CE_ID[0], "EE_HOST": "ee.example", "EE_PORT": "2883", "EE_USER": "root",
               "EE_TENANT": "csqt", "EE_CLUSTER": "tgbs", "EE_VERSION": EE_ID[0]}
        for label in ("CE", "EE"):
            env.update({label + "_TOOL": self.tool, label + "_CLIENT_CNF": str(cnf)})
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, env).start()
        patch("subprocess.run", side_effect=self.run_fake).start()
        names = ("run-20260101-%06d" % n for n in itertools.count())
        real = time.strftime
        patch.object(refresh.time, "strftime",
                     side_effect=lambda fmt, *a: next(names) if fmt.startswith("run-") else real(fmt, *a)).start()
        self.umask = os.umask(0o077)
        self.addCleanup(os.umask, self.umask)

    # ---- 替身 ----
    def done(self, args, text="", code=0):
        return subprocess.CompletedProcess(args, code, stdout=text.encode(), stderr=b"simulated failure")

    def kubectl(self, args):
        if "current-context" in args:
            return self.done(args, "default\n")
        if refresh.qtcut.GROUP in args:
            return self.done(args, '{"items":[]}')
        host, port = self.endpoint.rsplit(":", 1)
        data = {"configmap/titan-java-config": {"java.properties": "mysql.ip={0}\nmysql.port={1}\nmysql.clusterNodes={0}:{1}\n".format(host, port)},
                "configmap/titan-php-config": {"build.properties": "db.web.ip={0}\ndb.web.port={1}\ndb.agent_monitor.ip={0}\ndb.agent_monitor.port={1}\n".format(host, port)},
                "configmap/patrol-config": {"settings.yml": "application:\n  mysqlConfig:\n    addr: {}\n".format(self.endpoint)}}
        return self.done(args, json.dumps({"data": data[args[args.index("get") + 1]]}))

    def mysql(self, args, script):
        self.assertTrue(args[1].startswith("--defaults-file="))
        self.assertNotIn("-p", args)
        self.assertIn("--default-character-set=utf8mb4", args)        # 不依赖运行环境的区域设置
        end = "ce" if args[args.index("-h") + 1] == "ce.example" else "ee"
        db = args[args.index("-D") + 1] if "-D" in args else None
        query = args[args.index("-e") + 1] if "-e" in args else script.decode()
        if "DROP DATABASE" in query:
            self.assertEqual("ee", end)
            self.assertTrue(query.startswith("SET SESSION recyclebin = OFF;"))
            self.events.append("reset")
            # 进程在清空之后被强杀时，状态文件必须已经不是上一次的 ok
            self.assertEqual("running", self.status()["result"])
            self.rows["ee"] = {name: {} for name in self.dbs}
            return self.done(args)
        if "OB_VERSION()" in query:
            return self.done(args, "\t".join(self.identity[end]) + "\n")
        if "GV$OB_PROCESSLIST" in query:
            return self.done(args, "".join("\t".join(r) + "\n" for r in self.sessions))
        if "SCHEMATA" in query:
            return self.done(args, "utf8mb4\tutf8mb4_general_ci\n")
        if "SELECT COLUMN_NAME, COLUMN_TYPE" in query:
            return self.done(args, self.columns[end])
        if "SUM(`load`)" in query:
            self.assertEqual("SELECT COUNT(`load`), SUM(`load`), MIN(`load`), MAX(`load`) FROM", query.rsplit(" ", 1)[0])
            return self.done(args, self.totals[end])
        if "DBA_TAB_MODIFICATIONS" in query:
            return self.done(args, "queue_infos\n" if db == "qt_patrol" else "", 1 if self.stats_broken else 0)
        if "information_schema.TABLES" in query:
            return self.done(args, "".join(t + "\n" for t in self.rows[end][db]))
        self.assertIn("COUNT(*)", query)
        return self.done(args, "".join("{}\t{}\n".format(t, n) for t, n in self.rows[end][db].items()))

    def tool_run(self, args):
        self.assertIn("--no-sys", args)
        db, fmt = args[args.index("-D") + 1], ("ddl" if "--ddl" in args else "csv")
        exporting = args[args.index("-h") + 1] == "ce.example"
        self.events.append(("export" if exporting else "import", db, fmt))
        if (self.events[-1][0], db, fmt) == self.fail_on:
            return subprocess.CompletedProcess(args, 5)
        if exporting:
            (Path(args[args.index("-f") + 1]) / ("table." + fmt)).write_text(db)
            if fmt == "csv":
                self.dumped[db] = dict(self.rows["ce"][db])
                if self.moving and db == "qt_patrol":
                    self.rows["ce"][db]["queue_infos"] += 40   # 导出之后队列表继续变化
                if self.on_export:
                    self.on_export()
        elif fmt == "ddl":
            self.rows["ee"][db] = {t: 0 for t in self.dumped[db]}
        else:
            self.rows["ee"][db] = dict(self.dumped[db])
            if self.lose and self.lose[0] == db:
                self.rows["ee"][db][self.lose[1]] -= self.loss
        return subprocess.CompletedProcess(args, 0)

    def run_fake(self, args, **kwargs):
        if args[0] == "kubectl":
            return self.kubectl(args)
        if args[0] == "mysql":
            if "-e" in args and "HEX(CAST(" in args[-1]:
                self.assertIn("--quick", args)
                self.assertIn("--max-allowed-packet=1073741824", args)
                self.assertIn("HEX(CAST(`payload` AS BINARY))", args[-1])
                self.assertNotIn("`load`", args[-1])                 # 近似数值列不参与逐字节比较
                if "`body`" in args[-1]:                             # 大对象列只取长度和 MD5，不把内容取回来
                    self.assertIn("CONCAT(LENGTH(`body`), ':', MD5(`body`))", args[-1])
                    self.assertNotIn("HEX(CAST(`body`", args[-1])
                end = "ce" if args[args.index("-h") + 1] == "ce.example" else "ee"
                table = args[-1].split("`")[-2]
                n = self.rows[end][args[args.index("-D") + 1]][table]
                # 两端扫描顺序相反，行中包含空串、NULL 和带制表符/换行的二进制值。
                rows = [b"31\t\n", b"32\tNULL\n", b"33\t00090AFF\n"] * (n // 3 + 1)
                rows = rows[:n]
                if rows and self.content_error in (True, table) and end == "ee":
                    rows[0] = b"31\tNULL\n"
                kwargs["stdout"].writelines(rows if end == "ce" else reversed(rows))
                return self.done(args)
            return self.mysql(args, kwargs.get("input") or b"")
        if args == ["sort"]:
            return REAL_RUN(args, **kwargs)
        self.assertEqual(self.tool, args[0])
        return self.tool_run(args)

    def cli(self, *args):
        argv = [str(script)] + list(args)
        if args[0] == "run":
            argv += ["--schemas", str(self.schemas), "--expected-count", "3"]
        with patch.object(sys, "argv", argv + ["--work-root", str(self.root)]), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            refresh.main()
        return out.getvalue()

    def status(self):
        return json.loads((self.root / refresh.STATUS).read_text())

    def runs(self):
        return sorted(p.name for p in self.root.iterdir() if p.name.startswith("run-"))

    def final(self, critical_file=None):
        a = argparse.Namespace(schemas=self.schemas, expected_count=3, work_root=self.root, context="default",
                               ce_endpoint="ob-svc:2881", threads=2, keep=2, row_slack=0, row_tolerance=0,
                               execute=True)
        with refresh.work_lock(self.root), contextlib.redirect_stdout(io.StringIO()):
            refresh.refresh_locked(a, strict=True, critical_file=critical_file)

    # ---- 用例 ----
    def test_preview_only_reads(self):
        old = json.dumps(self.rows["ee"])
        self.assertIn("预览结束", self.cli("run"))
        self.assertEqual([], self.events)
        self.assertEqual(old, json.dumps(self.rows["ee"]))
        self.assertEqual([], self.runs())
        self.assertFalse((self.root / refresh.STATUS).exists())

    def test_refresh_replaces_copy_in_safe_order(self):
        self.cli("run", "--execute")
        kinds = [e if e == "reset" else e[0] + "-" + e[2] for e in self.events]
        self.assertEqual(["export-ddl"] * 3 + ["export-csv"] * 3 + ["reset"] + ["import-ddl"] * 3 + ["import-csv"] * 3, kinds)
        self.assertEqual(self.dumped, self.rows["ee"])          # 旧副本和多余的表都被替换
        status = self.status()
        self.assertEqual(("ok", 5, 1), (status["result"], status["tables"], status["moving_tables"]))
        self.assertEqual({"export", "reset", "import", "verify"}, set(status["seconds"]))
        self.assertIn("结果 ok", self.cli("status"))
        with self.assertRaisesRegex(ValueError, "没有刷新"):
            self.cli("status", "--max-age-hours", "0")

    def test_refuses_while_apps_use_the_target(self):
        old = json.dumps(self.rows["ee"])
        self.endpoint = "198.51.100.231:2883"
        with self.assertRaisesRegex(ValueError, "拒绝刷新"):
            self.cli("run", "--execute")
        self.endpoint = "ob-svc:2881"
        self.sessions = [["business_db", "qt_app", "12"]]
        with self.assertRaisesRegex(ValueError, "有会话"):
            self.cli("run", "--execute")
        self.assertEqual([], self.events)
        self.assertEqual(old, json.dumps(self.rows["ee"]))

    def test_refuses_wrong_identity_or_edition(self):
        for wrong, message in (((EE_ID[0], CE_ID[1], EE_ID[2]), "发行版"),      # 目标其实是社区版
                               ((EE_ID[0], "5.7.25", EE_ID[2]), "发行版"),
                               (("4.2.5.6", EE_ID[1], EE_ID[2]), "不符"),
                               ((EE_ID[0], EE_ID[1], "other"), "不符")):
            self.identity["ee"] = wrong
            with self.assertRaisesRegex(ValueError, message):
                self.cli("run", "--execute")
        self.identity = {"ce": EE_ID, "ee": EE_ID}
        with patch.dict(os.environ, {"CE_VERSION": EE_ID[0], "CE_TENANT": EE_ID[2]}):
            with self.assertRaisesRegex(ValueError, "发行版"):                   # 源端不是社区版
                self.cli("run", "--execute")
        with patch.dict(os.environ, {"EE_HOST": "CE.example", "EE_PORT": "2881", "EE_TENANT": "qt", "EE_CLUSTER": ""}):
            with self.assertRaisesRegex(ValueError, "同一个入口"):
                self.cli("run", "--execute")
        self.assertEqual([], self.events)

    def test_switch_during_export_leaves_target_untouched(self):
        old = json.dumps(self.rows["ee"])
        self.on_export = lambda: setattr(self, "endpoint", "198.51.100.231:2883")
        with self.assertRaisesRegex(ValueError, "拒绝刷新"):
            self.cli("run", "--execute")
        self.assertNotIn("reset", self.events)
        self.assertEqual(old, json.dumps(self.rows["ee"]))
        self.assertFalse((self.root / refresh.STATUS).exists())
        self.assertIn("未改动", (self.root / "history.log").read_text())

    def test_export_failure_keeps_previous_copy_and_status(self):
        self.cli("run", "--execute")
        self.events.clear()
        self.fail_on = ("export", "business_db", "csv")
        with self.assertRaises(ValueError):
            self.cli("run", "--execute")
        self.assertNotIn("reset", self.events)
        self.assertEqual("ok", self.status()["result"])
        self.assertIn("结果 ok", self.cli("status"))

    def test_import_failure_marks_copy_unusable(self):
        self.fail_on = ("import", "agent_monitor_db", "csv")
        with self.assertRaises(ValueError):
            self.cli("run", "--execute")
        self.assertEqual("failed", self.status()["result"])
        self.assertIn("已被改动", (self.root / "history.log").read_text())
        with self.assertRaisesRegex(ValueError, "不可用"):
            self.cli("status")

    def test_static_table_must_match_exactly(self):
        self.lose = ("business_db", "t_rule")
        with self.assertRaisesRegex(ValueError, "核对未通过"):
            self.cli("run", "--execute")
        status = self.status()
        self.assertEqual("failed", status["result"])
        self.assertEqual(["business_db.t_rule CE=5000 企业版=4999"], status["problems"])

    def test_frozen_refresh_rejects_250_rows_loaded_as_zero_and_ce_drift(self):
        self.moving = False
        self.lose, self.loss = ("qt_patrol", "queue_infos"), 250
        with self.assertRaisesRegex(ValueError, "核对未通过"):
            self.final()
        self.assertEqual("failed", self.status()["result"])
        self.assertIn("CE 导出前=250 导入后=250 企业版=0", self.status()["problems"][0])
        self.moving, self.lose = True, None
        with self.assertRaisesRegex(ValueError, "核对未通过"):
            self.final()
        self.assertIn("CE 导出前=250 导入后=290 企业版=250", self.status()["problems"][0])

    def test_strict_digest_includes_content_at_equal_counts_and_ignores_scan_order(self):
        self.moving = False
        self.final()
        self.assertEqual(("ok", "strict", 5), (self.status()["result"], self.status()["verification"],
                                               len(self.status()["critical_tables"])))
        critical = self.base / "critical"
        critical.write_text("qt_patrol.queue_infos\n")
        self.content_error = True
        with self.assertRaisesRegex(ValueError, "核对未通过"):
            self.final(critical)
        self.assertEqual(["qt_patrol.queue_infos 列或行内容不一致"], self.status()["problems"])
        for text in ("", "qt_patrol.typo\n"):
            critical.write_text(text)
            self.events.clear()
            with self.assertRaisesRegex(ValueError, "关键表清单"):
                self.final(critical)
            self.assertEqual([], self.events)

    def test_moving_table_needs_no_statistics_view(self):
        self.stats_broken = True
        self.cli("run", "--execute", "--row-slack", "0", "--row-tolerance", "0")
        self.assertEqual(("ok", 1), (self.status()["result"], self.status()["moving_tables"]))
        self.stats_broken = False
        self.lose = ("qt_patrol", "queue_infos")       # 有写入的表超出范围同样算失败
        with self.assertRaisesRegex(ValueError, "核对未通过"):
            self.cli("run", "--execute", "--row-slack", "0", "--row-tolerance", "0")

    def test_keeps_only_recent_run_directories(self):
        for _ in range(3):
            self.cli("run", "--execute", "--keep", "2")
        self.assertEqual(["run-20260101-000001", "run-20260101-000002"], self.runs())
        (self.root / "run-20250101-000000").mkdir()    # 没有标记文件的目录不属于本工具，不能删
        self.cli("run", "--execute", "--keep", "1")
        self.assertEqual(["run-20250101-000000", "run-20260101-000003"], self.runs())


    def test_strict_tolerates_float_formatting_and_type_spelling_but_not_float_damage(self):
        self.moving = False
        self.columns = {"ce": "id\tint(11)\npayload\tvarbinary(512)\nload\tfloat\n",
                        "ee": "id\tint\npayload\tvarbinary(512)\nload\tfloat\n"}
        self.totals["ee"] = "3\t1.5000001\t0.1\t0.9\n"             # 两个版本对同一批浮点数的文本略有不同
        self.final()
        status = self.status()
        self.assertEqual("ok", status["result"])
        self.assertIn("qt_patrol.queue_infos.id CE=int(11) 企业版=int", status["column_type_differences"])
        for damaged in ("3\t1.6\t0.1\t0.9\n", "2\t1.5\t0.1\t0.9\n", "3\t1.5\tNULL\t0.9\n"):
            self.totals["ee"] = damaged
            with self.assertRaisesRegex(ValueError, "核对未通过"):
                self.final()
            self.assertIn("列或行内容不一致", self.status()["problems"][0])

    def test_large_object_columns_are_hashed_on_the_server(self):
        self.moving = False
        self.columns = {end: "id\tint\npayload\tvarbinary(512)\nbody\tlongblob\nnote\tmediumtext\n" for end in ("ce", "ee")}
        self.final()
        self.assertEqual("ok", self.status()["result"])
        query, loose = refresh.digest_query([("id", "int(11)"), ("a", "longblob"), ("b", "text"), ("c", "double"),
                                             ("d", "varchar(20)"), ("e", "tinytext"), ("f", "blob")], "t")
        self.assertEqual(["c"], loose)
        self.assertEqual(4, query.count("MD5("))
        self.assertEqual(2, query.count("HEX(CAST("))

    def test_verify_rehearses_content_comparison_without_changing_anything(self):
        self.moving = False
        self.cli("run", "--execute")
        self.events.clear()
        flags = ("--schemas", str(self.schemas), "--expected-count", "3")
        self.assertIn("内容一致 5 张；行数不同未比对 0 张", self.cli("verify", *flags))
        self.rows["ce"]["business_db"]["t_agent"] += 1               # 副本之后 CE 又有写入：行数不同，跳过
        self.content_error = "queue_infos"                           # 近期有写入的表内容不同属于正常
        self.assertIn("内容一致 3 张；行数不同未比对 1 张；近期有写入且内容不同 1 张", self.cli("verify", *flags))
        self.content_error = "t_rule"                                # 静态表不同说明比对方法或副本有问题
        with self.assertRaisesRegex(ValueError, "1 张静态表"):
            self.cli("verify", *flags)
        self.assertEqual([], self.events)                            # 没有导出、清空或导入
        self.assertEqual("ok", self.status()["result"])
        (self.root / refresh.ACTIVE).write_text("{}")
        with self.assertRaisesRegex(ValueError, "承载业务"):
            self.cli("verify", *flags)


if __name__ == "__main__":
    unittest.main()
