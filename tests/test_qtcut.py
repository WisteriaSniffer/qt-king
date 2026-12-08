"""离线回归。所有 kubectl 调用均由内存模拟器接管。"""
import contextlib
import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

script = Path(__file__).resolve().parents[1] / "scripts" / "qtcut.py"
module_spec = importlib.util.spec_from_file_location("qtcut", str(script))
qt = importlib.util.module_from_spec(module_spec)
module_spec.loader.exec_module(qt)
VIP = "192.0.2.10"
TARGET = ["--vip", VIP, "--port", "2883"]


def obj(kind, name, **kwargs):
    return dict(kind=kind, metadata={"name": name, "uid": "uid-" + name, "resourceVersion": "1"}, **kwargs)


def podtemplate(cm):
    return {"metadata": {"annotations": {"example.test/keep": "true"}},
            "spec": {"containers": [{"name": "app", "envFrom": [{"secretRef": {"name": "existing-ref"}}]}],
                     "volumes": [{"name": "cfg", "configMap": {"name": cm}}]}}


class FakeKubectl:
    def __init__(self):
        java = ("mysql.type=oceanbase\r\nmysql.cluster=true\r\nmysql.ip=ob-svc\r\n"
                "mysql.port=2881\r\nmysql.clusterNodes=ob-svc:2881\r\nmysql.password={{ secret_ref }}\r\n")
        php = "db.web.ip=ob-svc\ndb.web.port=2881\ndb.agent_monitor.ip=ob-svc\ndb.agent_monitor.port=2881\n"
        patrol = ("other:\n  addr: independent:9000\napplication:\n  mysqlConfig:\n"
                  "    addr: 'tcp://ob-svc:2881/db' # reference\n    password: '{{ secret_ref }}'\n")
        self.configs = [
            obj("ConfigMap", cm, data={qt.FILES[cm]: val, "sibling": "preserve"})
            for cm, val in [("titan-java-config", java), ("titan-php-config", php), ("patrol-config", patrol)]]
        self.secrets = []
        self.ns = obj("Namespace", "qtsa")
        self.node = obj("Node", "n", status={"addresses": [{"type": "InternalIP", "address": "192.0.2.11"}]})
        self.items = [
            obj("Deployment", "svc", spec={"replicas": 3, "template": podtemplate("titan-java-config")},
                status={"replicas": 3, "readyReplicas": 3}),
            obj("StatefulSet", "state", spec={"replicas": 2, "template": podtemplate("titan-java-config")}),
            obj("DaemonSet", "titan-web", spec={"template": podtemplate("titan-php-config")},
                status={"desiredNumberScheduled": 2, "currentNumberScheduled": 2}),
            obj("CronJob", "task", spec={"jobTemplate": {"spec": {"template": podtemplate("patrol-config")}}}),
            obj("Deployment", "db-controller", spec={"replicas": 1, "template": podtemplate("other")}),
            obj("Pod", "svc-pod", spec=podtemplate("titan-java-config")["spec"], status={"phase": "Running"}),
            obj("Service", "ob-svc", spec={"clusterIP": "198.51.100.15"})]
        self.patches = []
        self.fail_once = None
        self.hold_node = False
        self.calls = 0
        self.files = {}
        self.stamp = 100
        self.scheduler_after_file = True
        self.on_runtime_get = None

    def by_ref(self, resource):
        return {qt.ref(x): x for x in [self.ns] + self.configs + self.items + self.secrets}[resource]

    def __call__(self, argv):
        self.calls += 1
        if argv == ["config", "current-context"]:
            return "offline\n"
        head = ["--context", "offline", "--namespace", "qtsa", "--request-timeout=30s"]
        assert argv[:len(head)] == head
        args = argv[len(head):]
        verb, resource = args[:2]
        if verb == "get":
            if resource == "secret/" + qt.DB_SECRET:
                assert args[2] == "-o" and args[3].endswith('{{index .data "mysql_passwd"}}')
                s = self.by_ref(resource)
                return "\n".join((s["metadata"]["uid"], s["metadata"]["resourceVersion"],
                                  str(s.get("immutable", False)).lower(), s["data"]["mysql_passwd"]))
            if resource == qt.RUNTIME_GROUP and self.on_runtime_get:
                self.on_runtime_get()
            if "-l" in args:
                assert resource == "nodes"
                return "node/n" if self.hold_node else ""
            lists = {"configmaps": self.configs, "nodes": [self.node], qt.GROUP: self.items,
                     qt.RUNTIME_GROUP: self.items}
            value = {"items": lists[resource]} if resource in lists else self.by_ref(resource)
            return json.dumps(value)
        if verb == "exec":
            cmd = args[args.index("--") + 1:]
            if cmd[:4] == ["python", "-B", "-c", qt.JAVA_PROBE]:
                path, expected, mode = cmd[4:]
                matches = self.files.get((resource, path)) == json.loads(expected)
                return json.dumps([matches, self.stamp, self.scheduler_after_file if mode == "scheduler" else None])
            if cmd[0] == "/usr/local/php/bin/php":
                assert cmd[1:4] == ["-r", qt.PHP_PROBE, "--"]
                return "ok" if json.loads(cmd[4]) == self.files.get((resource, "web")) else "mismatch"
            if cmd[-2] == qt.MSS_PROBE:
                assert args[args.index("-c") + 1] == "titan-mss-connector" and cmd[-1] == qt.JAVA_JSON
                expected = [a.split("=", 1)[1] for a in cmd[2:-2:2]]
                return "ok" if expected == self.files.get((resource, "mss")) else "mismatch"
            assert cmd[:2] == ["awk", "-v"] and cmd[-2] == qt.PATROL_PROBE
            if len(cmd) > 5 and self.files.get((resource, "patrol_login")) != cmd[4].split("=", 1)[1]:
                return "mismatch"
            return "ok" if cmd[2] == "wanted=" + self.files.get((resource, "patrol"), "") else "mismatch"
        assert verb == "patch" and "--patch-file" in args
        if self.fail_once == resource:
            self.fail_once = None
            raise qt.Stop("simulated conflict")
        target = self.by_ref(resource)
        ops = qt.read_json(Path(args[args.index("--patch-file") + 1]))
        assert ops[0] == {"op": "test", "path": "/metadata/resourceVersion",
                          "value": target["metadata"]["resourceVersion"]}
        for op in ops[1:]:
            path = [p.replace("~1", "/").replace("~0", "~") for p in op["path"][1:].split("/")]
            parent = target
            for key in path[:-1]:
                parent = parent[key]
            if op["op"] == "remove":
                del parent[path[-1]]
            else:
                parent[path[-1]] = op["value"]
        target["metadata"]["resourceVersion"] = str(int(target["metadata"]["resourceVersion"]) + 1)
        self.patches.append((resource, ops[1:]))
        return resource


class Cutover(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dest = Path(self.tmp.name) / "backup"
        self.api = FakeKubectl()
        self.addCleanup(patch.stopall)
        patch.object(qt, "command", self.api).start()
        self.old_umask = os.umask(0o077)
        self.addCleanup(os.umask, self.old_umask)
        self.cli("backup")

    def cli(self, action, *args):
        stdout = io.StringIO()
        with patch.object(sys, "argv", [str(script), action, str(self.dest)] + list(args)), contextlib.redirect_stdout(stdout):
            qt.main()
        self.assertNotIn("{{ secret_ref }}", stdout.getvalue())
        return stdout.getvalue()

    def prepare(self):
        self.cli("prepare", *TARGET)
        self.cli("plan", *TARGET)

    def publish(self):
        self.prepare()
        self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")

    def runtime_inventory(self):
        template = {"metadata": {}, "spec": {
            "volumes": [{"name": "dfs", "persistentVolumeClaim": {"claimName": "titan-dfs"}}],
            "containers": [{"name": "titan-backup", "volumeMounts": [{"name": "dfs", "mountPath": "/data/titan-dfs"}]}]}}
        self.api.items += [
            obj("Deployment", "titan-backup", spec={"replicas": 1, "template": template}),
            obj("Deployment", "titan-wisteria", spec={"replicas": 2, "template": podtemplate("titan-java-config")}),
            obj("Deployment", "titan-patrol", spec={"replicas": 1, "template": podtemplate("patrol-config")})]
        for ctrl in list(self.api.items):
            kind = ctrl["kind"]
            if kind not in ("Deployment", "DaemonSet", "StatefulSet") or not qt.tracked(ctrl):
                continue
            owner = ctrl
            n = qt.name(ctrl)
            if kind == "Deployment":
                owner = obj("ReplicaSet", n + "-rs")
                owner["metadata"]["ownerReferences"] = [{"uid": ctrl["metadata"]["uid"], "controller": True}]
                self.api.items.append(owner)
            replicas = ctrl["spec"].get("replicas", 2)
            ctrl.setdefault("status", {}).update(observedGeneration=1, updatedReplicas=replicas,
                                                updatedNumberScheduled=replicas)
            for i in range(replicas):
                p = obj("Pod", n+"-"+str(i), spec=copy.deepcopy(qt.pod_spec(ctrl)),
                        status={"phase":"Running", "conditions":[{"type":"Ready", "status":"True"}]})
                p["metadata"]["ownerReferences"] = [{"uid": owner["metadata"]["uid"], "controller": True}]
                self.api.items.append(p)
        self.dest = self.dest.parent / "runtime-backup"
        self.cli("backup")
        self.runtime_to("ob-svc", "2881")

    def runtime_to(self, host, port):
        address = host + ":" + port
        for pod in (o for o in self.api.items if o["kind"] == "Pod"):
            key = qt.name(pod)
            self.api.files[(key, qt.JAVA_JSON)] = [host, port, address]
            self.api.files[(key, qt.SHARED_JSON)] = [host, port, address]
            self.api.files[(key, qt.UPGRADE_JSON)] = [host, port, address]
            self.api.files[(key, "web")] = [host, port, host, port]
            self.api.files[(key, "patrol")] = address
            self.api.files[(key, "mss")] = [host, port, address]

    def test_backup_inputs_forward_retry_and_rollback(self):
        self.runtime_inventory()
        self.assertIn(qt.SHARED_JSON, (self.dest / "workloads.tsv").read_text())
        self.assertIn(qt.BACKUP, self.cli("status"))
        self.publish()
        check = ["--direction", "forward"]
        reload = [qt.BACKUP] + check
        with self.assertRaises(qt.Stop):
            self.cli("reload", *reload, "--execute")
        self.runtime_to(VIP, "2883")
        second = ("titan-wisteria-1", qt.JAVA_JSON)
        self.api.files[second] = ["ob-svc", "2881", qt.SOURCE]
        with self.assertRaises(qt.Stop):
            self.cli("reload", *reload, "--execute")
        self.runtime_to(VIP, "2883")
        self.api.files[("titan-backup-0", qt.SHARED_JSON)] = []
        with self.assertRaises(qt.Stop):
            self.cli("reload", *reload, "--execute")
        self.assertEqual(3, len(self.api.patches))
        self.runtime_to(VIP, "2883")
        self.api.scheduler_after_file = False
        self.cli("verify-runtime", *check, "--stage", "backup-inputs")
        self.cli("reload", *reload)
        self.assertEqual(3, len(self.api.patches))
        self.cli("reload", *reload, "--execute")
        self.cli("reload", *reload, "--execute")
        self.assertEqual(4, len(self.api.patches))
        self.assertEqual(1, self.api.by_ref(qt.BACKUP)["spec"]["replicas"])
        with self.assertRaisesRegex(qt.Stop, "schedule.py"):
            self.cli("verify-runtime", *check)
        self.api.scheduler_after_file = True
        self.cli("verify-runtime", *check)
        self.api.stamp += 1
        self.cli("reload", *reload, "--execute")
        self.assertEqual(5, len(self.api.patches))
        self.cli("restore-config", "--writers-fenced", "--execute")
        with self.assertRaises(qt.Stop):
            self.cli("reload", qt.BACKUP, "--direction", "rollback", "--execute")
        self.runtime_to("ob-svc", "2881")
        self.cli("reload", qt.BACKUP, "--direction", "rollback", "--execute")
        self.cli("verify-runtime", "--direction", "rollback")
        self.assertFalse(any("titan-env" in r for r, _ in self.api.patches))

    def test_runtime_drift_after_upgrade_and_manual_publish(self):
        self.runtime_inventory()
        self.prepare()
        for cm in self.api.configs:
            key = qt.FILES[qt.name(cm)]
            cm["data"][key] = (self.dest / "next" / key).read_text()
        self.runtime_to(VIP, "2883")
        args = ["--direction", "forward"] + TARGET
        self.cli("verify-runtime", *args)
        self.api.configs[0]["data"]["java.properties"] += "\nother.value=2\n"
        self.cli("verify-runtime", *args)
        self.api.files[("titan-patrol-0", "patrol")] = qt.SOURCE
        with self.assertRaisesRegex(qt.Stop, "titan-patrol-0"):
            self.cli("verify-runtime", *args)
        self.runtime_to(VIP, "2883")
        self.api.files[("titan-web-1", "web")] = [VIP, "2883", "ob-svc", "2881"]
        with self.assertRaisesRegex(qt.Stop, "titan-web-1"):
            self.cli("verify-runtime", *args)
        self.runtime_to(VIP, "2883")
        self.api.configs[2]["data"]["settings.yml"] = (self.dest / "original/settings.yml").read_text()
        with self.assertRaisesRegex(qt.Stop, "patrol-config"):
            self.cli("verify-runtime", *args)
        self.assertEqual([], self.api.patches)

    def test_backup_waits_for_writers_and_stopped_mode_includes_scheduler(self):
        self.runtime_inventory()
        self.publish()
        self.runtime_to(VIP, "2883")
        writer = self.api.by_ref("pod/titan-wisteria-1")
        writer["metadata"]["deletionTimestamp"] = "2026-12-01T00:00:00Z"
        with self.assertRaisesRegex(qt.Stop, "终止"):
            self.cli("reload", qt.BACKUP, "--direction", "forward", "--execute")
        del writer["metadata"]["deletionTimestamp"]
        self.cli("stop", qt.BACKUP, "--execute")
        self.api.items.remove(self.api.by_ref("pod/titan-backup-0"))
        with self.assertRaises(qt.Stop):
            self.cli("resume", qt.BACKUP, "--execute")
        self.api.files[("titan-wisteria-1", qt.SHARED_JSON)] = []
        with self.assertRaises(qt.Stop):
            self.cli("resume", qt.BACKUP, "--direction", "forward", "--execute")
        self.runtime_to(VIP, "2883")
        self.cli("resume", qt.BACKUP, "--direction", "forward", "--execute")
        # 即使没有其余运行对象，间接取配置的备份服务也要纳入 stopped 判定。
        self.api.items = [self.api.by_ref(qt.BACKUP)]
        with self.assertRaisesRegex(qt.Stop, "titan-backup"):
            self.cli("restore-config", "--mode", "stopped", "--execute")

    def test_backup_replacement_during_input_check(self):
        self.runtime_inventory()
        self.publish()
        self.runtime_to(VIP, "2883")
        generations = iter(("first", "replaced"))
        def restart_writer():
            pod = self.api.by_ref("pod/titan-wisteria-0")
            pod["status"]["containerStatuses"] = [{"name": "titan-wisteria", "containerID":next(generations)}]
        self.api.on_runtime_get = restart_writer
        with self.assertRaisesRegex(qt.Stop, "更替"):
            self.cli("reload", qt.BACKUP, "--direction", "forward", "--execute")
        self.assertEqual(3, len(self.api.patches))

    def test_patrol_package_offline_idempotent_and_drift(self):
        src = self.dest.parent / "upstream.yml"
        out = self.dest.parent / "candidate.yml"
        raw = ("{% if itai == true or itai == \"true\" %}\n{% set mysqlname = \"ob-svc\" %}\n"
               "{% set mysqlport = 2881 %}\n{% else %}\n{% set mysqlname = \"mysql-svc\" %}\n"
               "{% set mysqlport = 3306 %}\n{% endif %}\napiVersion: v1\nkind: ConfigMap\n"
               "metadata:\n  name: patrol-config\ndata:\n  settings.yml: |\n    application:\n"
               "      mysqlConfig:\n        addr: [% mysqlname %]:[% mysqlport %]\n  config.yml: |\n    other: unchanged\n")
        src.write_bytes(raw.replace("\n", "\r\n").encode())
        calls = self.api.calls
        with self.assertRaises(qt.Stop):
            self.cli("patrol-template", "--input", str(src), *TARGET)
        for _ in range(2):
            self.cli("patrol-template", "--input", str(src), "--output", str(out), *TARGET)
        expected = src.read_bytes().replace(b"ob-svc", VIP.encode()).replace(b"2881", b"2883")
        self.assertEqual(expected, out.read_bytes())
        self.assertIn(b"ob-svc", src.read_bytes())
        self.cli("patrol-template", "--input", str(out), *TARGET)
        with self.assertRaises(qt.Stop):
            self.cli("patrol-template", "--input", str(src), "--output", str(src), *TARGET)
        src.write_text(raw.replace("[% mysqlname %]:[% mysqlport %]", "ob-svc:2881"))
        with self.assertRaisesRegex(qt.Stop, "表达式"):
            self.cli("patrol-template", "--input", str(src), "--output", str(out), *TARGET)
        with self.assertRaises(qt.Stop):
            self.cli("patrol-template", "--input", str(self.dest / "original/settings.yml"), "--rendered", *TARGET)
        self.prepare()
        self.cli("patrol-template", "--input", str(self.dest / "next/settings.yml"), "--rendered", *TARGET)
        self.cli("patrol-template", "--rendered", "--input", str(self.dest / "original/settings.yml"),
                 "--direction", "rollback")
        with self.assertRaises(qt.Stop):
            self.cli("patrol-template", "--rendered", "--input", str(self.dest / "next/settings.yml"),
                     "--direction", "rollback")
        src.write_text(raw)
        self.cli("patrol-template", "--input", str(src), "--direction", "rollback")
        ipv6 = self.dest.parent / "v6-template.yml"
        self.cli("patrol-template", "--input", str(src), "--output", str(ipv6),
                 "--vip", "2001:db8::1", "--port", "2883")
        self.assertIn('set mysqlname = "[2001:db8::1]"', ipv6.read_text())
        self.assertEqual(calls, self.api.calls)

    def test_json_probe_and_scheduler_start_evidence(self):
        from unittest.mock import mock_open
        path = self.dest / "runtime.json"
        path.write_text(json.dumps({"mysql":{"ip":VIP, "port":2883, "clusterNodes":[VIP+":2883"],
                                            "password":"DO_NOT_DISPLAY"}}))
        args = [sys.executable, str(path), json.dumps([VIP, "2883", VIP+":2883"])]
        real_open = open
        files = {"/proc/stat":"btime 1000\n", "/proc/17/cmdline":b"python\x00/schedule.py\x00",
                 "/proc/17/stat":"17 (process name) S " + "0 "*18 + "500\n"}

        def read_file(key, *options):
            if key in files:
                return mock_open(read_data=files[key])(key, *options)
            return real_open(key, *options)

        def probe(stamp):
            os.utime(str(path), (stamp,stamp))
            out = io.StringIO()
            with patch("builtins.open", side_effect=read_file), patch.object(os, "listdir", return_value=["17"]), \
                    patch.object(os, "sysconf", return_value=100), patch.object(sys, "argv", args+["scheduler"]), \
                    contextlib.redirect_stdout(out):
                exec(qt.JAVA_PROBE, {})
            self.assertNotIn("DO_NOT_DISPLAY", out.getvalue())
            return json.loads(out.getvalue())

        self.assertEqual([True, 1000000000, True], probe(1000))
        self.assertEqual([True, 1010000000, False], probe(1010))
        files["/proc/17/cmdline"] = b"python\x00/another_job.py\x00"
        self.assertEqual(False, probe(1000)[2])

    @unittest.skipUnless(shutil.which("awk"), "运行巡检探针需要 awk")
    def test_real_patrol_probe_ignores_unrelated_addresses(self):
        path = self.dest / "settings-test.yml"
        source = ("application:\n  mysqlConfig:\n    addr: 'tcp://[2001:db8::2]:2883/db' # database\n"
                  "  other:\n    mysqlConfig:\n      addr: ob-svc:2881\n")
        path.write_text(source)
        cmd = ["awk", "-v", "wanted=[2001:db8::2]:2883", qt.PATROL_PROBE, str(path)]
        self.assertEqual("ok", subprocess.check_output(cmd).decode().strip())
        path.write_text(source.replace("[2001:db8::2]", "[2001:db8::3]"))
        self.assertEqual("mismatch", subprocess.check_output(cmd).decode().strip())

    def test_baseline_scheduler_and_mss_replica(self):
        self.runtime_inventory()
        self.api.scheduler_after_file = False
        args = ("--direction", "rollback")
        self.assertIn("基线待核实", self.cli("verify-runtime", *args, "--stage", "baseline"))
        with self.assertRaisesRegex(qt.Stop, "schedule.py"):
            self.cli("verify-runtime", *args)
        self.api.files[("titan-patrol-0", "mss")] = [VIP, "2883", VIP+":2883"]
        with self.assertRaisesRegex(qt.Stop, "titan-mss-connector"):
            self.cli("verify-runtime", *args, "--stage", "baseline")
        self.assertEqual([], self.api.patches)

    @unittest.skipUnless(shutil.which("awk"), "MSS 探针需要 awk")
    def test_real_mss_json_probe(self):
        path = self.dest / "mss.json"
        login = "svc@tenant#cluster"
        values = {"ip":VIP, "port":2883, "clusterNodes":[VIP+":2883"], "username":login,
                  "password":'sensitive "ip":"fake" ,{}[]', "nested":{"ip":"wrong"}}
        cfg = {"decoy":{"mysql":dict(values)}, "mysql":values}
        cmd = ["awk", "-v", "ip="+VIP, "-v", "port=2883", "-v", "eps="+VIP+":2883",
               "-v", "wanted_login="+login, qt.MSS_PROBE, str(path)]
        for indent in (None, 2):
            path.write_text(json.dumps(cfg, indent=indent))
            self.assertEqual(b"ok\n", subprocess.check_output(cmd))
        values["clusterNodes"] = VIP + ":2883"
        path.write_text(json.dumps(cfg))
        self.assertEqual(b"ok\n", subprocess.check_output(cmd))
        for field, wrong in (("ip", "other"), ("username", "other@tenant"), ("clusterNodes", [VIP+":2883","old:2881"])):
            path.write_text(json.dumps(dict(cfg, mysql=dict(values, **{field:wrong}))))
            self.assertEqual(b"mismatch\n", subprocess.check_output(cmd))
        path.write_text(json.dumps(cfg)[:-1])
        self.assertEqual(b"mismatch\n", subprocess.check_output(cmd))

    def auth_snapshot(self):
        self.api.configs.append(obj("ConfigMap", qt.ENV_CM, data={"titan-env.yml":"itai: true\n", "sibling":"keep"}))
        self.secret = obj("Secret", qt.DB_SECRET, data={"mysql_passwd":"dmVyc2lvbjE=", "unrelated":"private-untouched"})
        self.api.secrets.append(self.secret)
        self.dest = self.dest.parent / "auth-backup"
        self.cli("backup", "--with-db-auth")
        self.cli("prepare", *TARGET)
        self.cipher = self.dest.parent / "key.b64"
        self.cipher.write_text("dmVyc2lvbjI=\n")

    def test_credentials_partial_release_and_rollback(self):
        self.auth_snapshot()
        self.assertNotIn("private-untouched", (self.dest / "auth-before.json").read_text())
        self.assertEqual(0o600, (self.dest / "auth-before.json").stat().st_mode & 0o777)
        with self.assertRaisesRegex(qt.Stop, "prepare-auth"):
            self.cli("plan", *TARGET)
        self.cli("prepare-auth", "--login", "app@tenant#east", "--ciphertext-file", str(self.cipher))
        self.cli("plan", *TARGET)
        args = TARGET + ["--writers-fenced", "--execute"]
        with self.assertRaisesRegex(qt.Stop, "env-hook-held"):
            self.cli("apply-config", *args)
        with self.assertRaisesRegex(qt.Stop, "credential-rollout-tested"):
            self.cli("apply-config", *(args + ["--env-hook-held"]))
        self.assertEqual([], self.api.patches)
        flags = ["--env-hook-held", "--credential-rollout-tested"]
        self.api.fail_once = "configmap/" + qt.ENV_CM
        with self.assertRaisesRegex(qt.Stop, "conflict"):
            self.cli("apply-config", *(args + flags))
        self.assertEqual(4, len(self.api.patches))
        self.assertEqual("dmVyc2lvbjI=", self.secret["data"]["mysql_passwd"])
        self.cli("apply-config", *(args + flags))
        self.assertEqual("app@tenant#east", qt.login_env(self.api.configs[-1]["data"]["titan-env.yml"]))
        self.assertEqual(5, len(self.api.patches))
        self.cli("apply-config", *(args + flags))
        self.cli("restore-config", "--execute", "--writers-fenced", *flags)
        self.assertEqual("itai: true\n", self.api.configs[-1]["data"]["titan-env.yml"])
        self.assertEqual({"mysql_passwd":"dmVyc2lvbjE=", "unrelated":"private-untouched"}, self.secret["data"])
        self.assertEqual(10, len(self.api.patches))

    def test_credentials_drift_is_detected_prior_to_patching(self):
        self.auth_snapshot()
        args = ["--login", "app@tenant", "--ciphertext-file", str(self.cipher)]
        self.cipher.chmod(0o644)
        with self.assertRaisesRegex(qt.Stop, "属主"):
            self.cli("prepare-auth", *args)
        self.cipher.chmod(0o600)
        self.cli("prepare-auth", *args)
        auth = qt.read_json(self.dest / "auth-next.json")
        auth[qt.ENV_CM] += "unrelated: changed\n"
        qt.write_json(self.dest / "auth-next.json", auth)
        with self.assertRaisesRegex(qt.Stop, "登录名以外"):
            self.cli("plan", *TARGET)
        self.cli("prepare-auth", *args)
        self.secret["immutable"] = True
        with self.assertRaisesRegex(qt.Stop, "不可变"):
            self.cli("apply-config", *TARGET, "--execute")
        self.secret["immutable"] = False
        self.secret["data"]["mysql_passwd"] = "dGhpcmQ="
        with self.assertRaisesRegex(qt.Stop, "第三方改动"):
            self.cli("apply-config", *TARGET, "--execute")
        self.assertEqual([], self.api.patches)

    def test_resume_waits_for_complete_address_login_and_secret_release(self):
        self.auth_snapshot()
        self.cli("prepare-auth", "--login", "app@tenant#east", "--ciphertext-file", str(self.cipher))
        self.cli("verify-config", "--direction", "rollback")
        self.cli("stop", "deploy/svc", "--execute")
        flags = ["--execute", "--writers-fenced", "--env-hook-held", "--credential-rollout-tested"]
        self.api.fail_once = "configmap/" + qt.ENV_CM
        with self.assertRaisesRegex(qt.Stop, "conflict"):
            self.cli("apply-config", *(TARGET + flags))
        changes = len(self.api.patches)
        for direction in ("forward", "rollback"):
            with self.assertRaises(qt.Stop):
                self.cli("verify-config", "--direction", direction)
            with self.assertRaises(qt.Stop):
                self.cli("resume", "deploy/svc", "--direction", direction, "--execute")
        with self.assertRaises(qt.Stop):
            self.cli("resume", "deploy/svc", "--execute")
        self.assertEqual(changes, len(self.api.patches))
        self.assertEqual(0, self.api.by_ref("deployment/svc")["spec"]["replicas"])
        self.cli("apply-config", *(TARGET + flags))
        self.cli("verify-config", "--direction", "forward")
        with self.assertRaises(qt.Stop):
            self.cli("resume", "deploy/svc", "--direction", "rollback", "--execute")
        self.cli("resume", "deploy/svc", "--direction", "forward", "--execute")
        self.assertEqual(3, self.api.by_ref("deployment/svc")["spec"]["replicas"])

    def test_equal_addresses_do_not_allow_mixed_login_and_cipher(self):
        self.auth_snapshot()
        before = qt.direction_config(self.dest, "rollback")
        after = dict(before)
        after[qt.ENV_CM] = qt.login_env(before[qt.ENV_CM], "app@east")
        after[qt.DB_SECRET] = self.cipher.read_text().strip()
        self.secret["data"]["mysql_passwd"] = after[qt.DB_SECRET]
        cl = qt.live_cluster(self.dest)
        with self.assertRaisesRegex(qt.Stop, "登录名"):
            qt.check_published(cl, before, after)
        self.api.configs[-1]["data"]["titan-env.yml"] = after[qt.ENV_CM]
        qt.check_published(cl, before, after)

    def test_login_field_is_the_only_env_edit(self):
        env = '---\r\nother: ok\r\nmysql_username: "old@qt" # keep\r\n...\r\n'
        self.assertEqual(env.replace("old@qt", "a@b#c"), qt.login_env(env, "a@b#c"))
        self.assertEqual("old@qt", qt.login_env(env))
        empty = "itai: true\nother:\n  mysql_username: nested\n"
        self.assertEqual("root@qt", qt.login_env(empty))
        self.assertEqual(empty + 'mysql_username: "a@b"\n', qt.login_env(empty, "a@b"))
        with self.assertRaises(qt.Stop):
            qt.login_env("mysql_username: a@b\nmysql_username: c@d\n")

    def test_runtime_checks_staged_login_and_secret(self):
        self.runtime_inventory()
        self.auth_snapshot()
        login = "app@tenant#cluster"
        self.cli("prepare-auth", "--login", login, "--ciphertext-file", str(self.cipher))
        self.cli("apply-config", *TARGET, "--writers-fenced", "--env-hook-held",
                 "--credential-rollout-tested", "--execute")
        self.runtime_to(VIP, "2883")
        for (pod, path), value in list(self.api.files.items()):
            if path in (qt.JAVA_JSON, qt.UPGRADE_JSON, qt.SHARED_JSON, "mss"):
                value.append(login)
            elif path == "web":
                value.extend((login, login))
            elif path == "patrol":
                self.api.files[(pod, "patrol_login")] = login
        self.cli("verify-runtime", "--direction", "forward")
        self.api.files[("titan-patrol-0", "mss")][-1] = "old@qt"
        with self.assertRaisesRegex(qt.Stop, "titan-mss-connector"):
            self.cli("verify-runtime", "--direction", "forward")
        self.secret["data"]["mysql_passwd"] = "dGhpcmQ="
        with self.assertRaisesRegex(qt.Stop, "密文键"):
            self.cli("verify-runtime", "--direction", "forward")

    @unittest.skipUnless(shutil.which("php"), "运行 Web 探针需要 PHP CLI")
    def test_real_php_probe_compares_both_endpoints(self):
        path = self.dest / "build.json"
        values = {"web":{"ip":VIP, "port":2883}, "agent_monitor":{"ip":VIP,"port":"2883", "password":"private"}}
        probe = qt.PHP_PROBE.replace('"/data/app/www/titan-web/conf/build.json"', json.dumps(str(path)))
        cmd = ["php", "-r", probe, "--", json.dumps([VIP, "2883", VIP, "2883"])]
        path.write_text(json.dumps({"db":values}))
        self.assertEqual(b"ok", subprocess.check_output(cmd))
        values["agent_monitor"]["ip"] = "ob-svc"
        path.write_text(json.dumps({"db":values}))
        self.assertEqual(b"mismatch", subprocess.check_output(cmd))

    def test_backup_prepare_only_local_and_exact(self):
        self.assertEqual(0o700, self.dest.stat().st_mode & 0o777)
        self.assertIn("deployment/svc", (self.dest / "workloads.tsv").read_text())
        self.assertIn("existing-ref", (self.dest / "secret-refs.tsv").read_text())
        calls = self.api.calls
        self.prepare()
        self.prepare()
        self.assertEqual(calls, self.api.calls)
        java = (self.dest / "next/java.properties").read_bytes()
        orig = (self.dest / "original/java.properties").read_bytes()
        self.assertEqual(orig.replace(b"ob-svc", VIP.encode()).replace(b"2881", b"2883"), java)
        self.assertIn("independent:9000", (self.dest / "next/settings.yml").read_text())
        self.assertEqual([], self.api.patches)
        with self.assertRaises(qt.Stop):
            self.cli("backup")

    def test_patrol_prepare_uses_snapshot_endpoint_and_preserves_dsn_and_comment(self):
        cfg = self.api.by_ref("configmap/patrol-config")["data"]
        cfg["settings.yml"] = ("application:\n  mysqlConfig:\n"
                               "    addr: 'tcp(LOCAL-db.test:3277)/patrol?opt=1' # LOCAL-db.test:3277\n")
        self.dest = self.dest.parent / "alternate"
        self.cli("backup")
        self.prepare()
        self.prepare()
        updated = (self.dest / "next/settings.yml").read_text()
        self.assertIn("tcp(" + VIP + ":2883)/patrol?opt=1' # LOCAL-db.test:3277", updated)
        path = self.dest / "next/settings.yml"
        path.write_text(updated.replace(VIP, "unrelated.test"))
        with self.assertRaisesRegex(qt.Stop, "第三个值"):
            self.prepare()

    def test_apply_and_roll_back_without_scaling_or_restarting(self):
        old_items = copy.deepcopy(self.api.items)
        configs = {qt.name(o): o["data"].copy() for o in self.api.configs}
        self.prepare()
        self.cli("apply-config", *TARGET)
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--execute")
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--mode", "stopped", "--execute")
        self.assertEqual([], self.api.patches)
        self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.assertEqual(3, len(self.api.patches))
        self.cli("apply-config", *TARGET, "--execute")
        self.assertEqual(3, len(self.api.patches))
        self.assertEqual(old_items, self.api.items)
        self.cli("restore-config", "--writers-fenced", "--execute")
        self.assertEqual(old_items, self.api.items)
        for o in self.api.configs:
            self.assertEqual(configs[qt.name(o)], o["data"])

    def test_rolling_reload_separate_and_idempotent(self):
        self.publish()
        dep = self.api.by_ref("deployment/svc")
        self.cli("reload", "deploy/svc", "--direction", "forward")
        self.assertEqual(3, len(self.api.patches))
        self.cli("reload", "deploy/svc", "--direction", "forward", "--execute")
        self.cli("reload", "deploy/svc", "--direction", "forward", "--execute")
        self.assertEqual(4, len(self.api.patches))
        self.assertEqual(3, dep["spec"]["replicas"])
        self.assertEqual("true", dep["spec"]["template"]["metadata"]["annotations"]["example.test/keep"])
        self.cli("reload", "ds/titan-web", "--direction", "forward", "--execute")
        self.assertNotIn("nodeSelector", self.api.by_ref("daemonset/titan-web")["spec"]["template"]["spec"])
        self.cli("restore-config", "--writers-fenced", "--execute")
        self.cli("reload", "deploy/svc", "--direction", "rollback", "--execute")
        self.assertTrue(dep["spec"]["template"]["metadata"]["annotations"]["cutover.qtsa.local/reload-id"].endswith("-rollback"))

    def test_partial_failure_and_retry(self):
        self.prepare()
        self.api.fail_once = "configmap/titan-php-config"
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.assertTrue((self.dest / "release.json").is_file())
        self.assertEqual(1, len(self.api.patches))
        with self.assertRaises(qt.Stop):
            self.cli("reload", "deploy/svc", "--direction", "forward", "--execute")
        self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.assertEqual(3, len(self.api.patches))

    def test_partial_failure_can_roll_back(self):
        self.prepare()
        self.api.fail_once = "configmap/patrol-config"
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.cli("restore-config", "--writers-fenced", "--execute")
        for o in self.api.configs:
            key = qt.FILES[qt.name(o)]
            self.assertEqual((self.dest / "original" / key).read_bytes(), o["data"][key].encode())

    def test_drift_and_namespace_protection(self):
        self.prepare()
        self.api.configs[1]["data"]["build.properties"] += "outside.change=1\n"
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.assertEqual([], self.api.patches)
        self.api.ns["metadata"]["uid"] = "other-cluster"
        with self.assertRaises(qt.Stop):
            self.cli("stop", "deployment/svc", "--execute")

    def test_maintenance_original_state_and_guards(self):
        self.cli("stop", "deployment/svc", "--execute")
        self.cli("resume", "deployment/svc", "--execute")
        self.assertEqual(3, self.api.by_ref("deployment/svc")["spec"]["replicas"])
        with self.assertRaises(qt.Stop):
            self.cli("stop", "deployment/db-controller", "--execute")
        sts = self.api.by_ref("statefulset/state")
        sts["spec"]["persistentVolumeClaimRetentionPolicy"] = {"whenScaled": "Delete"}
        with self.assertRaises(qt.Stop):
            self.cli("stop", "sts/state", "--execute")
        self.api.hold_node = True
        with self.assertRaises(qt.Stop):
            self.cli("stop", "ds/titan-web", "--execute")
        self.api.hold_node = False
        self.cli("stop", "ds/titan-web", "--execute")
        self.cli("resume", "ds/titan-web", "--execute")
        self.assertNotIn("nodeSelector", self.api.by_ref("daemonset/titan-web")["spec"]["template"]["spec"])
        self.cli("stop", "cj/task", "--execute")
        self.assertTrue(self.api.by_ref("cronjob/task")["spec"]["suspend"])
        self.cli("resume", "cj/task", "--execute")
        self.assertNotIn("suspend", self.api.by_ref("cronjob/task")["spec"])

    def test_invalid_candidate_and_ondelete(self):
        self.prepare()
        patrol = self.dest / "next/settings.yml"
        text = patrol.read_text()
        patrol.write_text(text.replace(VIP, "192.0.2.100"))
        with self.assertRaises(qt.Stop):
            self.cli("plan", *TARGET)
        patrol.write_text(text)
        self.publish()
        self.api.by_ref("statefulset/state")["spec"]["updateStrategy"] = {"type": "OnDelete"}
        with self.assertRaises(qt.Stop):
            self.cli("reload", "sts/state", "--direction", "forward", "--execute")

    def test_full_stopped_path_waits_for_terminating_pod(self):
        self.prepare()
        for resource in ("deploy/svc", "sts/state", "ds/titan-web", "cj/task"):
            self.cli("stop", resource, "--execute")
        # 模拟控制器收敛，还剩一只 Terminating 的 Pod。
        self.api.by_ref("deployment/svc")["status"] = {"replicas": 0}
        self.api.by_ref("daemonset/titan-web")["status"] = {"desiredNumberScheduled": 0, "currentNumberScheduled": 0}
        pod = self.api.by_ref("pod/svc-pod")
        pod["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        with self.assertRaisesRegex(qt.Stop, "pod/svc-pod"):
            self.cli("verify-config", "--direction", "rollback", "--require-stopped")
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--mode", "stopped", "--execute")
        self.api.items.remove(pod)
        self.cli("verify-config", "--direction", "rollback", "--require-stopped")
        with self.assertRaisesRegex(qt.Stop, "writers-fenced"):
            self.cli("apply-config", *TARGET, "--mode", "stopped", "--execute")
        self.cli("apply-config", *TARGET, "--mode", "stopped", "--writers-fenced", "--execute")
        self.cli("restore-config", "--mode", "stopped", "--writers-fenced", "--execute")
        for resource in ("deploy/svc", "sts/state", "ds/titan-web", "cj/task"):
            self.cli("resume", resource, "--execute")
        self.assertEqual(2, self.api.by_ref("statefulset/state")["spec"]["replicas"])

    def test_frozen_plan_and_sibling_config_key(self):
        self.publish()
        self.api.configs[0]["data"]["sibling"] = "external update"
        next_file = self.dest / "next/java.properties"
        next_file.write_bytes(next_file.read_bytes() + b"test.nonsecret=1\n")
        with self.assertRaises(qt.Stop):
            self.cli("apply-config", *TARGET, "--writers-fenced", "--execute")
        self.cli("restore-config", "--writers-fenced", "--execute")
        self.assertEqual("external update", self.api.configs[0]["data"]["sibling"])


if __name__ == "__main__":
    unittest.main()
