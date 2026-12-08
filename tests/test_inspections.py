"""Exercise the inspection scripts through their management-host entry points."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


class Inspection(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"],
                        KUBECTL=str(self.root / "kubectl"), PYTHONPATH=str(self.root),
                        FIXTURE=str(self.root), PYTHONDONTWRITEBYTECODE="1")

    def program(self, name, source):
        path = self.root / name
        path.write_text("#!" + sys.executable + "\n" + source)
        path.chmod(0o700)


class Egress(Inspection):
    def setUp(self):
        super().setUp()
        self.manager = socket.socket()
        self.addCleanup(self.manager.close)
        self.manager.bind(("127.0.0.1", 0))
        self.manager.listen(10)
        self.port = str(self.manager.getsockname()[1])
        self.items, self.results = [], {}
        self.nodes = [self.node("worker", zone="a", pool="db")]
        self.program("kubectl", """
import json, os, subprocess, sys
from pathlib import Path
root = Path(os.environ["FIXTURE"])
data = json.loads((root / "inventory").read_text())
args = sys.argv[1:]
if "get" in args:
    resource = args[args.index("get") + 1]
    if resource == os.environ.get("DENY"): sys.exit(1)
    print(json.dumps({"items": data["nodes" if resource == "nodes" else "items"]}))
elif "exec" in args:
    pod = args[args.index("exec")+1]
    with (root / "calls").open("a") as f:
        print(pod, *args[-2:], file=f)
    if os.environ.get("LOCAL_PROBE") == "1":
        sys.exit(subprocess.call(args[args.index("--")+1:]))
    print(data["results"].get(pod, "OPEN bash"))
else:
    sys.exit(1)
""")

    @staticmethod
    def node(name, **labels):
        return {"kind": "Node", "metadata": {"name": name, "labels": labels}, "status": {
            "addresses": [{"type": "InternalIP", "address": "192.0.2.1"}]}}

    @staticmethod
    def owner(uid):
        return [{"controller": True, "uid": uid}]

    def deploy(self, name, pod_name, result="OPEN bash", hostnet=False):
        spec = {"nodeSelector": {"zone": "a", "pool": "db"}, "hostNetwork": hostnet,
                "volumes": [{"configMap": {"name": "titan-java-config"}}], "containers": [{"name": name}]}
        self.items += [
            {"kind": "Deployment", "metadata": {"uid": name, "name": name},
             "spec": {"template": {"spec": spec}, "replicas": 1}},
            {"kind": "ReplicaSet", "metadata": {"uid": name + "-rs", "ownerReferences": self.owner(name)}},
            {"kind": "Pod", "metadata": {"name": pod_name, "ownerReferences": self.owner(name + "-rs")},
             "spec": dict(spec, nodeName="worker"), "status": {"phase": "Running"}}]
        self.results[pod_name] = result

    def check(self, *extra):
        (self.root / "inventory").write_text(json.dumps({"items": self.items, "results": self.results, "nodes": self.nodes}))
        return subprocess.run([str(SCRIPTS / "ee_access.sh"), *extra, "127.0.0.1", self.port, "fixtures"],
                              env=self.env, capture_output=True, text=True)

    def test_tests_both_workloads_on_same_node(self):
        self.deploy("first", "pod-a")
        self.deploy("second", "pod-b", "CLOSED nc")
        p = self.check()
        self.assertEqual(p.returncode, 1, p.stderr)
        self.assertIn("CLOSED nc", p.stdout)
        self.assertEqual(len((self.root / "calls").read_text().splitlines()), 2)

    def test_maintenance_pod_cannot_substitute_for_business(self):
        self.deploy("app", "real-pod", "NOTOOL")
        self.items.append({"kind": "Pod", "metadata": {"name": "app-maintenance"},
                           "spec": {"nodeName": "worker", "containers": [{"name": "tool"}]},
                           "status": {"phase": "Running"}})
        p = self.check()
        self.assertEqual(p.returncode, 1, p.stderr)
        self.assertNotIn("app-maintenance", (self.root / "calls").read_text())

    def test_relay_has_distinct_manager_and_pod_destinations(self):
        self.deploy("app", "real-pod")
        self.nodes.append(self.node("one-label-only", pool="db"))
        p = self.check("--relay", "relay.invalid", "3306")
        self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
        self.assertNotIn("one-label-only", p.stdout)
        self.assertEqual((self.root / "calls").read_text().strip(), "real-pod relay.invalid 3306")
        self.manager.close()
        p = self.check("--relay", "relay.invalid", "3306")
        self.assertEqual(p.returncode, 1, p.stderr)
        self.assertIn("管理机 不通", p.stdout)

    def test_each_required_node_and_network_must_be_covered(self):
        self.deploy("api", "api-0")
        self.deploy("events", "events-0", hostnet=True)
        self.nodes.append(self.node("other", pool="db", zone="a"))
        p = self.check()
        self.assertEqual(p.returncode, 1, p.stderr)
        for net in ("Pod网络", "主机网络"):
            self.assertIn("other " + net + " 未取得成功结果", p.stdout)

    def test_idle_candidate_node_is_checked_through_another_pod(self):
        # 候选节点上现在没有连库的 Pod：用它上面的其他 Pod 确认节点地址已放通。
        self.deploy("api", "api-0")
        self.nodes.append(self.node("idle", pool="db", zone="a"))
        helper = {"kind": "Pod", "metadata": {"name": "log-agent"},
                  "spec": {"nodeName": "idle", "containers": [{"name": "agent"}]}, "status": {"phase": "Running"}}
        self.items.append(helper)
        p = self.check()
        self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
        self.assertIn("idle Pod网络 现在没有连库的 Pod，改用其他 Pod log-agent", p.stdout)
        # 这个节点的地址没有放通时，同样要报不通过。
        self.results["log-agent"] = "CLOSED nc"
        p = self.check()
        self.assertEqual(p.returncode, 1, p.stderr + p.stdout)

    def test_inventory_error_is_distinct(self):
        self.env["DENY"] = "deployments,statefulsets,daemonsets,replicasets,pods"
        self.assertEqual(self.check().returncode, 2)

    def test_probe_runs_in_pod_with_required_node_affinity(self):
        self.deploy("app", "app-0")
        self.nodes.append(self.node("unsuitable", zone="a", pool="db"))
        self.items[0]["spec"]["template"]["spec"]["affinity"] = {"nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchFields": [
                {"key": "metadata.name", "operator": "In", "values": ["worker"]}]}]}}}
        self.env["LOCAL_PROBE"] = "1"
        p = self.check()
        self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
        self.assertNotIn("unsuitable", p.stdout)


class MongoCoverage(Inspection):
    def setUp(self):
        super().setUp()
        self.program("kubectl", """
import os, subprocess, sys
a = sys.argv[1:]
if "get" in a:
    print("Zml4dHVyZQ==")
elif "exec" in a:
    sys.exit(subprocess.call([sys.executable, "-B", "-c", a[-1]]))
else:
    sys.exit(1)
""")
        (self.root / "titan_utils.py").write_text('def decrypt_string(*args): return "fixture-only-password"\n')
        self.program("mongo", 'import os,sys\nsys.stdin.read()\nsys.stdout.write(os.environ["ROWS"])\nsys.exit(int(os.environ["RC"]))')

    def check(self, rows, client=0):
        collector = subprocess.run([str(SCRIPTS / "mongo_fields.sh")], env=dict(self.env, ROWS=rows, RC=str(client)),
                                   capture_output=True, text=True)
        report = self.root / "out.tsv"
        report.write_text(collector.stdout)
        summary = subprocess.run([sys.executable, str(SCRIPTS / "mongo_fields_summary.py"), str(report)],
                                 env=self.env, capture_output=True, text=True)
        return collector.returncode, summary.returncode, summary.stdout + summary.stderr

    def test_complete_and_partial_manifests(self):
        row = "COL\tapp\tfirst\t1\tgroupId:int\n"
        for tail in ("ERR\tapp\tsecond\n", "MORE\tapp\t1\tsecond\n", ""):
            with self.subTest(tail=tail):
                a, b, report = self.check("DB\tapp\t2\n" + row + tail + "DONE\n")
                self.assertEqual((a, b), (2, 2))
                self.assertIn("groupId", report)
                self.assertIn("部分覆盖", report)
        self.assertEqual(self.check("DB\tapp\t1\n" + row + "DONE\n")[:2], (0, 0))

    def test_failed_auth_truncation_client_error_and_empty_catalog(self):
        for rows, rc in [("AUTH_FAILED\n", 1), ("DB\tapp\t1\n", 0),
                         ("DB\tapp\t1\nCOL\tapp\tc\t1\tid:int\nDONE\n", 1), ("DONE\n", 0)]:
            with self.subTest(rows=rows, client=rc):
                self.assertEqual(self.check(rows, rc)[:2], (1, 1))
