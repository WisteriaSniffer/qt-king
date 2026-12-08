"""切换命令的本地回归。集群由内存模拟器接管，数据库由替身应答，不连接任何真实系统。"""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

here = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sw = load("qtswitch", here.parent / "scripts" / "qtswitch.py")
base = load("qtcut_fakes", here / "test_qtcut.py")      # 只借用其中的集群模拟器
qc = sw.qtcut
VIP, PORT = "198.51.100.9", "2883"
CE_ID = ("4.2.0.0", "5.7.25-OceanBase_CE-v4.2.0.0", "qt")
EE_ID = ("4.2.5.7", "5.7.25-OceanBase-v4.2.5.7", "csqt")
RELEASE = "3.4.1.69-hive-20261104185625"
NAMES = [("DaemonSet", "titan-web", "titan-php-config"), ("Deployment", "titan-gateway", "titan-java-config"),
         ("Deployment", "titan-user-srv", "titan-java-config"), ("StatefulSet", "titan-job-srv", "titan-java-config"),
         ("Deployment", "titan-patrol", "patrol-config"), ("Deployment", "titan-wisteria", "titan-java-config")]


class Cluster(base.FakeKubectl):
    def __init__(self, events):
        super().__init__()
        self.events = events
        self.probes, self.clients = [], []
        self.probe_identity = list(EE_ID) + ["qt_app"]
        self.cipher_ok = True
        self.items = [o for o in self.items if o["kind"] == "Service"]
        for kind, name, cm in NAMES:
            template = base.podtemplate(cm)
            template["spec"]["containers"][0]["image"] = "registry.example/" + name + ":" + RELEASE
            self.items.append(base.obj(kind, name, spec={"replicas": 2, "template": template}))
        backup = {"metadata": {}, "spec": {
            "volumes": [{"name": "dfs", "persistentVolumeClaim": {"claimName": "titan-dfs"}}],
            "containers": [{"name": "titan-backup", "volumeMounts": [{"name": "dfs", "mountPath": "/data/titan-dfs"}]}]}}
        self.items.append(base.obj("Deployment", "titan-backup", spec={"replicas": 1, "template": backup}))
        self.configs.append(base.obj("ConfigMap", qc.ENV_CM, data={"titan-env.yml": "itai: true\n"}))
        self.configs.append(base.obj("ConfigMap", "titan-app-version", data={"titan-app-version": RELEASE}))
        self.secrets.append(base.obj("Secret", qc.DB_SECRET, data={"mysql_passwd": "dmVyc2lvbjE="}))
        self.common_tag, self.upgrade_log = RELEASE, "1700000000"
        self.slow_exit = 0          # 停止后还要轮询几次，旧 Pod 才退出
        self.on_env_change = None
        self.converge()

    def converge(self):
        for o in self.items:
            if o["kind"] == "DaemonSet":
                n = 0 if qc.HOLD in o["spec"]["template"]["spec"].get("nodeSelector", {}) else 2
                o["status"] = {"desiredNumberScheduled": n, "currentNumberScheduled": n, "numberReady": n}
            elif o["kind"] in ("Deployment", "StatefulSet"):
                o["status"] = {"replicas": o["spec"]["replicas"], "readyReplicas": o["spec"]["replicas"]}

    def __call__(self, argv, input_bytes=None):
        args = argv[5:]
        if args == ["get", "secret/" + qc.DB_SECRET, "-o", "jsonpath={.data.pbeconfig}"]:
            return "Zml4dHVyZQ=="
        if args[:2] == ["exec", "-i"]:
            assert "Fixture!App" not in str(argv)
            if args[-1] == sw.CHECK_CIPHER:
                assert json.loads(input_bytes.decode()) == ["Fixture!App", "dmVyc2lvbjI=", "Zml4dHVyZQ=="]
                return "ok" if self.cipher_ok else "mismatch"
            assert args[2:5] in (["appnet", "-c", "sql"], ["hostnet", "-c", "sql"])
            assert args[args.index("-h") + 1] == VIP and args[args.index("-P") + 1] == PORT
            assert "--defaults-file=/dev/stdin" in args and args[args.index("-u") + 1] == "qt_app@csqt#tgbs"
            assert "CURRENT_USER()" in args[-1] and input_bytes == b'[client]\npassword="Fixture!App"\n'
            self.probes.append(args[2])
            self.clients.append(args[args.index("MYSQL_TEST_LOGIN_FILE=/dev/null") + 1])
            return "\t".join(self.probe_identity) + "\n"
        if args[:1] == ["exec"]:
            assert args[1:5] == ["titan-deploy-0", "-c", "titan-deploy", "--"]
            return "common_tag: " + self.common_tag + "\n" if args[5] == "grep" else self.upgrade_log + "\n"
        if args[:2] == ["get", qc.GROUP] and self.slow_exit:
            self.slow_exit -= 1
            if not self.slow_exit:
                self.converge()
        result = super().__call__(argv)
        if args[:1] == ["patch"]:
            self.events.append(("patch", args[1]))
            if not self.slow_exit:
                self.converge()
            if args[1] == "configmap/" + qc.ENV_CM and self.on_env_change:
                self.on_env_change()
        return result


class Switch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.dest, self.root = self.base / "bk", self.base / "work"
        self.root.mkdir()
        self.dbs = ["qt_patrol", "agent_monitor_db", "business_db"]
        self.schemas = self.base / "schemas.txt"
        self.schemas.write_text("\n".join(self.dbs) + "\n")
        cnf = self.base / "cnf"
        cnf.touch(mode=0o600)
        app_cnf = self.base / "app.cnf"
        app_cnf.touch(mode=0o600)
        app_cnf.write_text('[client]\npassword="Fixture!App"\n')
        self.events = []
        self.api = Cluster(self.events)
        self.next = {"ce": {"business_db": {"t_agent": 1000001, "t_rule": 5001, "t_new": 1}, "qt_patrol": {"queue": 77}},
                     "ee": {"business_db": {"t_agent": 540539, "t_rule": 5001, "t_new": 1}, "qt_patrol": {"queue": 90}}}
        self.sessions = {"ce": 0, "ee": 0}     # 还要查询几次，该端的业务会话才消失
        self.identity = {"ce": CE_ID, "ee": EE_ID}
        self.ee_forbidden = self.ee_down = False
        env = {"CE_HOST": "ce.example", "CE_PORT": "2881", "CE_USER": "root", "CE_TENANT": "qt", "CE_CLUSTER": "",
               "CE_VERSION": CE_ID[0], "CE_CLIENT_CNF": str(cnf), "EE_HOST": "ee.example", "EE_PORT": "2883",
               "EE_USER": "root", "EE_TENANT": "csqt", "EE_CLUSTER": "tgbs", "EE_VERSION": EE_ID[0],
               "EE_CLIENT_CNF": str(cnf), "QT_APP_CNF": str(app_cnf), "QT_PROBE_CONTAINERS": "appnet/sql hostnet/sql",
               "QT_CE_ENDPOINT": "ob-svc:2881", "QT_CRITICAL_TABLES": "", "QT_WORK_ROOT": str(self.root)}
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, env).start()
        patch.object(qc, "command", self.api).start()
        patch("subprocess.run", side_effect=self.mysql).start()
        patch.object(sw.time, "sleep").start()
        patch.object(qc, "verify_runtime", side_effect=lambda d, c, direction, stage: self.events.append(("verify", direction))).start()
        # 备份服务恢复前对 Wisteria 副本和共享文件的核对由 test_qtcut 覆盖，这里只模拟它暂时未就绪
        self.shared_file_pending = 0
        patch.object(qc, "backup_inputs", side_effect=self.backup_inputs).start()
        self.umask = os.umask(0o077)
        self.addCleanup(os.umask, self.umask)
        with contextlib.redirect_stdout(io.StringIO()):
            qc.backup(self.dest, True)
            qc.prepare(self.dest, VIP, int(PORT))
            cipher = self.base / "key.b64"
            cipher.write_text("dmVyc2lvbjI=\n")
            qc.prepare_auth(self.dest, "qt_app@csqt#tgbs", cipher)
        self.copy_status("ok")
        self.events.clear()

    def copy_status(self, result):
        qc.write_json(self.root / sw.obrefresh.STATUS, {
            "run": "run-x", "result": result, "started": time.strftime("%Y-%m-%d %H:%M:%S"), "seconds": {},
            "scope": sw.obrefresh.replica_scope(sw.obrefresh.side("CE", False), sw.obrefresh.side("EE", False),
                                                self.dbs, "ob-svc:2881")})

    def backup_inputs(self, *args, **kwargs):
        if self.shared_file_pending:
            self.shared_file_pending -= 1
            raise qc.Stop("deployment/titan-wisteria 正在收敛")

    def mysql(self, args, **kwargs):
        self.assertEqual("mysql", args[0])
        self.assertNotIn("-p", args)
        self.assertIn("--default-character-set=utf8mb4", args)        # 表定义含中文，latin1 会读不出来
        end = "ce" if args[args.index("-h") + 1] == "ce.example" else "ee"
        self.assertFalse(end == "ee" and self.ee_forbidden, "不应访问企业版")
        if end == "ee" and self.ee_down:
            return subprocess.CompletedProcess(args, 1, stdout=b"", stderr=b"ERROR 2003 (HY000): Can't connect to server")
        db = args[args.index("-D") + 1] if "-D" in args else None
        query = args[args.index("-e") + 1] if "-e" in args else (kwargs.get("input") or b"").decode()

        def done(text=""):
            return subprocess.CompletedProcess(args, 0, stdout=text.encode(), stderr=b"")
        if "OB_VERSION()" in query:
            return done("\t".join(self.identity[end]) + "\n")
        if "GV$OB_PROCESSLIST" in query:
            busy = self.sessions[end] > 0
            self.sessions[end] -= busy
            return done("business_db\troot\t3\n" if busy else "")
        if "information_schema.COLUMNS" in query:
            return done("".join(t + "\n" for t in self.next[end].get(db, {})))
        if "SHOW CREATE TABLE" in query:
            self.assertNotIn("--raw", args)
            rows = []
            for table in re.findall(r"^SHOW CREATE TABLE `([^`]+)`;$", query, re.M):
                value = self.next[end][db][table]
                option = "" if value == 1 else " AUTO_INCREMENT = %d" % value
                rows.append("{0}\tCREATE TABLE `{0}` (\\n  `id` int NOT NULL AUTO_INCREMENT\\n){1} "
                            "AUTO_INCREMENT_MODE = 'ORDER'\n".format(table, option))
            return done("".join(rows))
        changes = re.findall(r"ALTER TABLE `(\w+)`\.`(\w+)` AUTO_INCREMENT = (\d+);", query)
        self.assertTrue(changes, query)
        for schema, table, value in changes:
            self.assertGreater(int(value), self.next[end][schema][table])     # 只上调
            self.next[end][schema][table] = int(value)
        self.events.append(("alter", end, len(changes)))
        return done()

    def cli(self, action, *flags):
        argv = [str(sw.__file__), action, str(self.dest), "--schemas", str(self.schemas), "--expected-count", "3",
                "--hook-wait", "0"] + list(flags)
        if action == "to-ee":
            argv += ["--vip", VIP, "--port", PORT, "--work-root", str(self.root)]
        with patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()) as out:
            sw.main()
        return out.getvalue()

    def java(self):
        data = self.api.by_ref("configmap/titan-java-config")["data"]["java.properties"]
        return qc.property_value(data, "mysql.clusterNodes")

    def patched(self):
        return [e[1] for e in self.events if e[0] == "patch"]

    # ---- 用例 ----
    def test_order_follows_snapshot_and_places_unknown_in_the_middle(self):
        full = set(sw.STOP_ORDER)
        self.assertEqual(set(sw.RESUME_ORDER), full)
        self.assertEqual((sw.STOP_ORDER, []), sw.arrange(full, sw.STOP_ORDER, ("deployment/titan-patrol",)))
        stop, resume, unknown = sw.orders(self.dest)
        self.assertEqual(["daemonset/titan-web", "deployment/titan-gateway", "deployment/titan-user-srv",
                          "statefulset/titan-job-srv", "deployment/titan-patrol", qc.WISTERIA, qc.BACKUP], stop)
        self.assertEqual([qc.WISTERIA, "deployment/titan-user-srv", "statefulset/titan-job-srv",
                          "deployment/titan-gateway", "deployment/titan-patrol", "daemonset/titan-web", qc.BACKUP], resume)
        self.assertEqual([], unknown)
        extra = full | {"deployment/titan-new-srv"}
        stop, unknown = sw.arrange(extra, sw.STOP_ORDER, ("deployment/titan-patrol", qc.WISTERIA, qc.BACKUP))
        self.assertEqual(["deployment/titan-new-srv"], unknown)
        self.assertEqual(stop.index("deployment/titan-patrol") - 1, stop.index("deployment/titan-new-srv"))
        resume, _ = sw.arrange(extra, sw.RESUME_ORDER, ("deployment/titan-gateway",))
        self.assertEqual((qc.WISTERIA, qc.BACKUP), (resume[0], resume[-1]))
        self.assertEqual(resume.index("deployment/titan-gateway") - 1, resume.index("deployment/titan-new-srv"))

    def test_preview_changes_nothing(self):
        self.assertIn("预览结束", self.cli("to-ee"))
        self.assertEqual([], self.events)
        self.assertEqual("ob-svc:2881", self.java())

    def test_missing_autoincrement_table_blocks_forward_before_stop(self):
        del self.next["ee"]["business_db"]["t_agent"]
        for flags in ((), ("--execute",)):
            with self.subTest(flags=flags), self.assertRaisesRegex(ValueError, r"EE.*business_db\.t_agent"):
                self.cli("to-ee", *flags)
        self.assertEqual([], self.events)
        self.assertFalse((self.dest / "release.json").exists())

    def test_missing_autoincrement_table_blocks_rollback_before_stop(self):
        self.cli("to-ee", "--execute")
        del self.next["ce"]["business_db"]["t_rule"]
        self.events.clear()
        with self.assertRaisesRegex(ValueError, r"CE.*business_db\.t_rule"):
            self.cli("to-ce", "--execute")
        self.assertEqual([], self.events)
        self.assertEqual(VIP + ":" + PORT, self.java())

    def test_extra_target_autoincrement_table_keeps_its_value(self):
        self.next["ee"]["business_db"]["extra_table"] = 93
        self.cli("to-ee", "--execute")
        self.assertEqual(93, self.next["ee"]["business_db"]["extra_table"])
        self.assertEqual(VIP + ":" + PORT, self.java())

    def test_table_lost_after_preflight_blocks_all_alters_and_publish(self):
        self.next["ee"]["qt_patrol"]["queue"] = 1
        original = sw.obrefresh.guard_sessions

        def guard(target, dbs):
            original(target, dbs)
            if target["label"] == "EE":
                del self.next["ee"]["business_db"]["t_agent"]

        with patch.object(sw.obrefresh, "guard_sessions", side_effect=guard):
            with self.assertRaisesRegex(ValueError, r"EE.*business_db\.t_agent"):
                self.cli("to-ee", "--execute")
        self.assertEqual(sw.orders(self.dest)[0], self.patched())
        self.assertEqual(1, self.next["ee"]["qt_patrol"]["queue"])
        self.assertFalse(any(event[0] == "alter" for event in self.events))
        self.assertFalse((self.dest / "release.json").exists())

    def test_round_trip(self):
        stop, resume, _ = sw.orders(self.dest)
        configs = {"configmap/" + cm for cm in qc.FILES} | {"configmap/titan-env", "secret/" + qc.DB_SECRET}
        self.cli("to-ee", "--execute")
        done = self.patched()
        self.assertEqual(stop, done[:7])
        self.assertEqual(("alter", "ee", 1), self.events[7])            # 停完之后、发布之前对齐自增
        self.assertEqual(configs, set(done[7:12]))
        self.assertEqual(resume, done[12:])
        self.assertEqual(("verify", "forward"), self.events[-1])
        self.assertEqual(VIP + ":" + PORT, self.java())
        self.assertEqual(1000001, self.next["ee"]["business_db"]["t_agent"])
        self.assertEqual(90, self.next["ee"]["qt_patrol"]["queue"])     # 已经更大的不动
        self.assertEqual("forward", sw.state(self.dest, sw.qtcut.live_cluster(self.dest)))

        self.next["ee"]["business_db"]["t_agent"] = 1000500             # 企业版期间又发了一些编号
        self.events.clear()
        self.cli("to-ce", "--execute")
        done = self.patched()
        self.assertEqual(stop, done[:7])
        self.assertEqual(("alter", "ce", 2), self.events[7])            # t_agent 和 queue 都要追上企业版
        self.assertEqual(configs, set(done[7:12]))
        self.assertEqual(resume, done[12:])
        self.assertEqual(("verify", "rollback"), self.events[-1])
        self.assertEqual("ob-svc:2881", self.java())
        self.assertEqual((1000500, 90), (self.next["ce"]["business_db"]["t_agent"], self.next["ce"]["qt_patrol"]["queue"]))
        self.assertEqual(2, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])
        self.assertNotIn(qc.HOLD, self.api.by_ref("daemonset/titan-web")["spec"]["template"]["spec"].get("nodeSelector", {}))
        self.assertEqual(2, len(list(self.dest.glob("autoinc-*.sql"))))
        self.assertIn("切回 CE 完成", (self.dest / "switch.log").read_text())

    def test_refuses_before_touching_anything(self):
        self.copy_status("failed")
        with self.assertRaisesRegex(ValueError, "不可用"):
            self.cli("to-ee", "--execute")
        self.copy_status("ok")
        self.api.common_tag = "3.4.2.0-hive-20270101000000"
        with self.assertRaisesRegex(ValueError, "自动升级"):
            self.cli("to-ee", "--execute")
        self.api.common_tag = RELEASE
        self.identity["ee"] = (EE_ID[0], CE_ID[1], EE_ID[2])
        with self.assertRaisesRegex(ValueError, "发行版"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)

    def test_unknown_component_needs_confirmation(self):
        self.api.items.append(base.obj("Deployment", "titan-new-srv",
                                       spec={"replicas": 1, "template": base.podtemplate("titan-java-config")}))
        self.api.converge()
        self.dest = self.base / "bk2"
        with contextlib.redirect_stdout(io.StringIO()):
            qc.backup(self.dest, True)
            qc.prepare(self.dest, VIP, int(PORT))
            qc.prepare_auth(self.dest, "qt_app@csqt#tgbs", self.base / "key.b64")
        self.events.clear()
        with self.assertRaisesRegex(ValueError, "titan-new-srv"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)
        self.cli("to-ee", "--execute", "--accept-unknown")
        self.assertEqual("deployment/titan-new-srv", self.patched()[4])

    def test_hook_activity_stops_before_resume_and_rerun_continues(self):
        def restart():
            self.api.by_ref(qc.WISTERIA)["status"] = {"replicas": 1}
        self.api.on_env_change = restart
        with self.assertRaisesRegex(ValueError, "被拉起"):
            self.cli("to-ee", "--execute")
        self.assertEqual(0, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])
        self.assertNotIn(("verify", "forward"), self.events)
        self.api.on_env_change = None
        self.api.converge()
        self.events.clear()
        out = self.cli("to-ee", "--execute")                            # 配置已发布，重跑只做恢复
        self.assertIn("跳过停服和发布", out)
        self.assertEqual(sw.orders(self.dest)[1], self.patched())
        self.assertEqual(("verify", "forward"), self.events[-1])

    def test_upgrade_started_by_hook_is_reported(self):
        self.api.on_env_change = lambda: setattr(self.api, "upgrade_log", "1700009999")
        with self.assertRaisesRegex(ValueError, "启动了升级"):
            self.cli("to-ee", "--execute")
        self.assertEqual(0, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])

    def test_waits_for_pods_and_old_sessions(self):
        self.api.slow_exit, self.sessions["ce"], self.shared_file_pending = 3, 2, 2
        self.cli("to-ee", "--execute")
        self.assertEqual(("verify", "forward"), self.events[-1])
        self.assertEqual((0, 0, 0), (self.api.slow_exit, self.sessions["ce"], self.shared_file_pending))
        self.assertEqual(1, self.api.by_ref(qc.BACKUP)["spec"]["replicas"])

    def test_lingering_sessions_block_the_publish(self):
        self.sessions["ce"] = 10 ** 6
        with self.assertRaisesRegex(ValueError, "仍未满足"):
            self.cli("to-ee", "--execute", "--session-timeout", "0")
        self.assertEqual("ob-svc:2881", self.java())
        self.assertFalse(any(e[0] == "alter" for e in self.events))
        # 停到一半放弃：to-ce 按原配置把组件恢复起来，不发布任何东西
        self.assertEqual(0, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])
        self.sessions["ce"] = 0
        self.events.clear()
        self.ee_forbidden = True                                        # 企业版此时连不上也不影响放弃
        self.cli("to-ce", "--execute")
        self.assertEqual(sw.orders(self.dest)[1], self.patched())
        self.assertEqual(2, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])
        self.assertEqual(("verify", "rollback"), self.events[-1])
        self.assertFalse((self.dest / "release.json").exists())

    def test_final_refresh_runs_between_stop_and_publish(self):
        os.unlink(str(self.root / sw.obrefresh.STATUS))                 # 用最终刷新时不要求已有副本
        old_next = self.next["ee"]["business_db"].pop("t_agent")
        tool = self.base / "tool"
        tool.touch(mode=0o700)

        def fake(a, strict, critical_file):
            self.assertEqual(("ob-svc:2881", True, self.root.resolve()), (a.ce_endpoint, a.execute, a.work_root))
            self.assertTrue(strict)
            self.assertEqual((0, 0), (a.row_slack, a.row_tolerance))
            self.assertIsNone(critical_file)
            self.copy_status("ok")
            status = qc.read_json(self.root / sw.obrefresh.STATUS)
            qc.write_json(self.root / sw.obrefresh.STATUS, dict(status, verification="strict"))
            self.assertEqual("ob-svc:2881", self.java())
            self.next["ee"]["business_db"]["t_agent"] = old_next       # 最终刷新补回缺表
            self.events.append(("refresh",))
        with patch.dict(os.environ, {"CE_TOOL": str(tool), "EE_TOOL": str(tool)}), \
                patch.object(sw.obrefresh, "refresh_locked", side_effect=fake):
            self.cli("to-ee", "--execute", "--final-refresh")
        self.assertEqual([("refresh",), ("alter", "ee", 1)], self.events[7:9])

    def test_unreachable_target_is_an_incident_and_nothing_is_stopped(self):
        self.cli("to-ee", "--execute")
        self.events.clear()
        self.ee_down = True
        for flags in ((), ("--execute",)):
            with self.subTest(flags=flags), self.assertRaisesRegex(ValueError, "按故障处理"):
                self.cli("to-ce", *flags)
        self.assertEqual([], self.events)                               # 没有停任何组件
        self.assertEqual(VIP + ":" + PORT, self.java())
        self.assertEqual(2, self.api.by_ref("deployment/titan-gateway")["spec"]["replicas"])
        self.ee_down = False
        self.cli("to-ce", "--execute")
        self.assertEqual(("verify", "rollback"), self.events[-1])

    def test_switch_back_after_nights_on_the_target(self):
        for end in ("ce", "ee"):
            self.next[end]["agent_monitor_db"] = {"agent_monitor": 1, "agent_monitor_2026_11_05": 9}
        self.cli("to-ee", "--execute")
        monitor = self.next["ee"]["agent_monitor_db"]
        monitor["agent_monitor_2026_12_05"] = 57                        # 23:59 在企业版上轮转出的新表
        monitor["agent_monitor"] = 31
        del monitor["agent_monitor_2026_11_05"]                         # 05:04 在企业版上清理掉的旧表
        self.events.clear()
        self.assertIn("预览结束", self.cli("to-ce"))
        self.cli("to-ce", "--execute")
        self.assertEqual(("verify", "rollback"), self.events[-1])
        self.assertEqual({"agent_monitor": 31, "agent_monitor_2026_11_05": 9}, self.next["ce"]["agent_monitor_db"])
        self.assertEqual("ob-svc:2881", self.java())

    def test_shared_lock_covers_preflight_publish_and_resume(self):
        with sw.obrefresh.work_lock(self.root):
            for action in ("to-ee", "to-ce"):
                with self.assertRaisesRegex(ValueError, "正在运行"):
                    self.cli(action, "--execute")
        self.assertEqual([], self.events)
        def cron(*args):
            with self.assertRaisesRegex(ValueError, "正在运行"):
                sw.obrefresh.refresh(sw.argparse.Namespace(work_root=self.root))
        with patch.object(sw, "probe_app", side_effect=cron), patch.object(qc, "verify_runtime", side_effect=cron):
            self.api.on_env_change = cron
            self.cli("to-ee", "--execute")
            self.cli("to-ce", "--execute")
        with self.assertRaisesRegex(ValueError, "需重新刷新"):
            self.cli("to-ee", "--execute")

    def test_single_failed_config_read_never_bypasses_failed_refresh(self):
        self.copy_status("failed")
        def read(argv, *args):
            if argv[5:7] == ["get", "configmap/titan-java-config"]:
                raise qc.Stop("模拟 K8s 读取超时")
            return self.api(argv, *args)
        with patch.object(qc, "command", side_effect=read), self.assertRaisesRegex(qc.Stop, "读取超时"):
            self.cli("to-ee", "--execute")
        with self.assertRaisesRegex(ValueError, "副本不可用"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)

    def test_only_this_partial_release_can_resume_after_rechecking_its_copy(self):
        def fail(argv, *args):
            if argv[5:7] == ["patch", "configmap/titan-php-config"]:
                raise qc.Stop("模拟发布中断")
            return self.api(argv, *args)
        with patch.object(qc, "command", side_effect=fail), self.assertRaisesRegex(qc.Stop, "发布中断"):
            self.cli("to-ee", "--execute")
        self.assertEqual("mixed", sw.state(self.dest, qc.live_cluster(self.dest)))
        self.events.clear()
        self.copy_status("running")
        with self.assertRaisesRegex(ValueError, "副本不可用"):
            self.cli("to-ee", "--execute")
        self.copy_status("ok")
        status = self.root / sw.obrefresh.STATUS
        qc.write_json(status, dict(qc.read_json(status), run="another"))
        with self.assertRaisesRegex(ValueError, "批次"):
            self.cli("to-ee", "--execute")
        marker = self.root / sw.obrefresh.ACTIVE
        record = qc.read_json(marker)
        marker.unlink()
        with self.assertRaisesRegex(ValueError, "混合"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)
        qc.write_json(marker, record)
        self.copy_status("ok")
        # 都是本轮的合法值，但跳过 PHP 把更靠后的巡检对象改成目标值，不能当作断点。
        patrol = self.api.by_ref("configmap/patrol-config")["data"]
        original = patrol["settings.yml"]
        patrol["settings.yml"] = qc.direction_config(self.dest, "forward")["patrol-config"]
        with self.assertRaisesRegex(qc.Stop, "发布顺序"):
            self.cli("to-ee", "--execute")
        patrol["settings.yml"] = original
        self.cli("to-ee", "--execute")
        self.assertEqual(("verify", "forward"), self.events[-1])

    def test_foreign_config_aborts_before_any_stop(self):
        self.api.by_ref("configmap/titan-env")["data"]["titan-env.yml"] += "foreign: true\n"
        with self.assertRaisesRegex(qc.Stop, "不符"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)

    def test_an_ee_snapshot_cannot_replace_the_original_or_run_a_final_refresh(self):
        self.cli("to-ee", "--execute")
        with self.assertRaisesRegex(qc.Stop, "CE 业务地址"):
            qc.backup(self.base / "wrong", True)
        # 模拟旧版从 EE 取到的完整快照。
        original = self.dest
        self.dest = self.base / "foreign"
        with contextlib.redirect_stdout(io.StringIO()):
            qc.backup(self.dest, True, VIP + ":" + PORT)
        self.events.clear()
        for action, flags in (("to-ce", ()), ("to-ee", ("--final-refresh",))):
            with self.subTest(action=action), self.assertRaisesRegex(qc.Stop, "CE 业务地址"):
                self.cli(action, "--execute", *flags)
        with self.assertRaisesRegex(ValueError, "首次切出"):
            self.cli("to-ce", "--execute", "--ce-endpoint", VIP + ":" + PORT)
        with self.assertRaisesRegex(ValueError, "拒绝刷新"):
            sw.obrefresh.refresh(sw.argparse.Namespace(work_root=self.root))
        self.assertEqual([], self.events)
        self.dest = original
        self.cli("to-ce", "--execute")
        self.assertEqual("ob-svc:2881", self.java())

    def test_probe_checks_each_business_route_and_rejects_wrong_password_user_or_tenant(self):
        self.cli("to-ee")
        self.assertEqual(["appnet", "hostnet"], self.api.probes)
        self.api.cipher_ok = False
        with self.assertRaisesRegex(ValueError, "密文不一致"):
            self.cli("to-ee", "--execute")
        self.api.cipher_ok = True
        for index, wrong in ((0, "other-version"), (1, CE_ID[1]), (2, "other-tenant"), (3, "other-user")):
            self.api.probe_identity = list(EE_ID) + ["qt_app"]
            self.api.probe_identity[index] = wrong
            with self.assertRaisesRegex(ValueError, "应用登录未通过"):
                self.cli("to-ee", "--execute")
        with patch.dict(os.environ, {"QT_PROBE_CONTAINERS": ""}), self.assertRaisesRegex(ValueError, "业务网络出口"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)

    def test_each_probe_container_can_name_its_own_client(self):
        with patch.dict(os.environ, {"QT_PROBE_CONTAINERS": "appnet/sql=obclient hostnet/sql"}):
            self.cli("to-ee")
        self.assertEqual((["appnet", "hostnet"], ["obclient", "mysql"]), (self.api.probes, self.api.clients))
        with patch.dict(os.environ, {"QT_PROBE_CONTAINERS": "appnet/sql=psql"}), \
                self.assertRaisesRegex(ValueError, "=客户端"):
            self.cli("to-ee")

    def test_standalone_probe_before_first_refresh(self):
        (self.root / sw.obrefresh.STATUS).unlink()
        argv = [sw.__file__, "probe", str(self.dest), "--vip", VIP, "--port", PORT]
        with patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()):
            sw.main()
        self.assertEqual(["appnet", "hostnet"], self.api.probes)
        self.assertEqual([], self.events)
        self.assertFalse((self.root / sw.obrefresh.ACTIVE).exists())

    def test_candidate_cipher_check_returns_only_a_match_result(self):
        payload = ["Fixture!App", "Y2lwaGVy", "Y29uZmln"]
        def decrypt(cipher, config):
            self.assertEqual(("cipher", "config"), (cipher, config))
            print("sensitive fixture output")
            return b"Fixture!App"
        product = sw.argparse.Namespace(decrypt_string=decrypt)
        for plain, expected in (("Fixture!App", "ok"), ("different", "mismatch")):
            payload[0] = plain
            with patch.dict(sys.modules, {"titan_utils": product}), patch.object(sys, "path", sys.path[:]), \
                    patch.object(sys, "stdin", io.StringIO(json.dumps(payload))), \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                exec(sw.CHECK_CIPHER, {})
            self.assertEqual(expected, output.getvalue().strip())

    def test_second_pod_route_failure_keeps_ce_running(self):
        def unreachable(argv, *args):
            if argv[5:8] == ["exec", "-i", "hostnet"]:
                raise qc.Stop("模拟中转连接超时")
            return self.api(argv, *args)
        with patch.object(qc, "command", side_effect=unreachable), self.assertRaisesRegex(ValueError, "hostnet/sql.*连接超时"):
            self.cli("to-ee", "--execute")
        self.assertEqual(["appnet"], self.api.probes)
        self.assertEqual([], self.events)

    def test_final_refresh_failure_holds_writers_and_preserves_ce_configuration(self):
        tool = self.base / "tool"
        tool.touch(mode=0o700)
        with patch.dict(os.environ, {"CE_TOOL": str(tool), "EE_TOOL": str(tool)}), \
                patch.object(sw.obrefresh, "refresh_locked", side_effect=ValueError("内容不一致")), \
                self.assertRaisesRegex(ValueError, "内容不一致"):
            self.cli("to-ee", "--execute", "--final-refresh")
        self.assertEqual(sw.orders(self.dest)[0], self.patched())
        self.assertEqual("ob-svc:2881", self.java())
        self.assertFalse((self.dest / "release.json").exists())
        with self.assertRaisesRegex(ValueError, "拒绝刷新"):
            sw.obrefresh.refresh(sw.argparse.Namespace(work_root=self.root))

    def test_refresh_must_match_environment_and_schema_inventory(self):
        path = self.root / sw.obrefresh.STATUS
        status = qc.read_json(path)
        del status["scope"]
        qc.write_json(path, status)
        with self.assertRaisesRegex(ValueError, "重新刷新"):
            self.cli("to-ee", "--execute")
        self.copy_status("ok")
        with patch.dict(os.environ, {"EE_CLUSTER": "elsewhere"}), self.assertRaisesRegex(ValueError, "刷新记录未对应"):
            self.cli("to-ee", "--execute")
        self.assertEqual([], self.events)

    def test_cutover_without_a_cycle_record_can_still_roll_back(self):
        self.cli("to-ee", "--execute")
        (self.root / sw.obrefresh.ACTIVE).unlink()
        (self.dest / "switch-work-root.json").unlink()
        self.next["ee"]["business_db"]["made_on_ee"] = 12                 # 没有切出时的表清单，也不被企业版新表挡住
        self.cli("to-ce", "--execute")
        self.assertEqual(("verify", "rollback"), self.events[-1])
        self.assertNotIn("made_on_ee", self.next["ce"]["business_db"])

if __name__ == "__main__":
    unittest.main()
