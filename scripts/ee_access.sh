#!/usr/bin/env bash
# 在管理机执行。仅使用 Python 3 标准库和 kubectl，可通过 bash -s 直接传入。
# 直连：ee_access.sh EE地址 EE端口 [命名空间]
# 中转：ee_access.sh --relay 中转地址 中转端口 EE地址 EE端口 [命名空间]
# 0 全部覆盖，1 有不通或未测的出口，2 参数或清单有误。
#
# 验收分两层：每一个正在运行的连库 Pod 都要测到通，这一层验证的是业务 Pod 自己的出口（包括网络策略）；
# 连库组件可能被调度到的每个节点、每种网络也都要测到通，这一层验证的是防火墙有没有放通这个节点的地址。
# 某个节点上现在没有连库的 Pod 时，第二层改用这个节点上的其他 Pod 来测，并在输出里注明。
# 节点上有连库的 Pod 却测不了或不通时，不会用其他 Pod 代替。
exec python3 -B - "$@" <<'PY'
import argparse
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import sys

CONFIG_MAPS = {"titan-java-config", "titan-php-config", "patrol-config"}
CONTROLLERS = {"Deployment", "StatefulSet", "DaemonSet"}
PROBE = r"""
h=$1; p=$2
if command -v bash >/dev/null && command -v timeout >/dev/null; then
    timeout 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' probe "$h" "$p" 2>/dev/null && echo 'OPEN bash' || echo 'CLOSED bash'
elif command -v python3 >/dev/null || command -v python >/dev/null; then
    py=$(command -v python3 || command -v python)
    "$py" -c 'import socket,sys; socket.create_connection((sys.argv[1],int(sys.argv[2])),5).close()' "$h" "$p" 2>/dev/null && echo 'OPEN python' || echo 'CLOSED python'
elif command -v nc >/dev/null; then
    if nc -z -w 5 "$h" "$p" >/dev/null 2>&1 || nc -w 5 "$h" "$p" </dev/null >/dev/null 2>&1; then echo 'OPEN nc'; else echo 'CLOSED nc'; fi
elif command -v curl >/dev/null; then
    case "$h" in *:*) h="[$h]" ;; esac
    t=$(curl --noproxy '*' -s -o /dev/null -w '%{time_connect}' --connect-timeout 5 --max-time 6 "telnet://$h:$p" </dev/null 2>/dev/null)
    code=$?
    case "$code" in 0|7|28|52|56) ;; *) echo NOTOOL; exit ;; esac
    case "$t" in ''|*[!0-9.,]*) echo NOTOOL ;; *[1-9]*) echo 'OPEN curl' ;; *) echo 'CLOSED curl' ;; esac
else
    echo NOTOOL
fi
"""


def endpoint(host, port):
    host = host.strip("[]")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", host):
            raise ValueError("无效的主机名")
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError("无效的 TCP 端口")
    return host, int(port)


def uses_database(spec):
    for volume in spec.get("volumes", []):
        for source in [volume] + volume.get("projected", {}).get("sources", []):
            if source.get("configMap", {}).get("name") in CONFIG_MAPS:
                return True
    for container in spec.get("containers", []) + spec.get("initContainers", []):
        for entry in container.get("envFrom", []):
            if entry.get("configMapRef", {}).get("name") in CONFIG_MAPS:
                return True
        for entry in container.get("env", []):
            if entry.get("valueFrom", {}).get("configMapKeyRef", {}).get("name") in CONFIG_MAPS:
                return True
    return False


def owner_uid(obj):
    return next((r["uid"] for r in obj["metadata"].get("ownerReferences", []) if r.get("controller")), None)


def matches_requirement(requirement, attributes):
    key, op = requirement["key"], requirement["operator"]
    values = requirement.get("values", [])
    if op == "Exists":
        return key in attributes
    if op == "DoesNotExist":
        return key not in attributes
    value = attributes.get(key)
    if op == "In":
        return value in values
    if op == "NotIn":
        return value not in values
    if op in ("Gt", "Lt") and len(values) == 1:
        try:
            actual, limit = int(value), int(values[0])
        except (TypeError, ValueError):
            return False
        return actual > limit if op == "Gt" else actual < limit
    raise ValueError("无法识别节点亲和条件 " + op)


def candidate_node(node, spec):
    name = node["metadata"]["name"]
    labels = node["metadata"].get("labels", {})
    if spec.get("nodeName") and spec["nodeName"] != name:
        return False
    if any(labels.get(k) != v for k, v in spec.get("nodeSelector", {}).items()):
        return False
    affinity = spec.get("affinity", {}).get("nodeAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution")
    if affinity is None:
        return True
    for term in affinity["nodeSelectorTerms"]:
        expressions, fields = term.get("matchExpressions", []), term.get("matchFields", [])
        if (expressions or fields) and all(matches_requirement(r, labels) for r in expressions) and all(
                matches_requirement(r, {"metadata.name": name}) for r in fields):
            return True
    return False


def inventory(kube, resource):
    result = subprocess.run(kube + ["get", resource, "-o", "json"], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, check=False, timeout=45)
    if result.returncode:
        raise ValueError("读不到集群清单 " + resource)
    items = json.loads(result.stdout)["items"]
    if not isinstance(items, list):
        raise ValueError("集群清单格式异常 " + resource)
    return items


def probe_pod(kube, pod, component, target):
    name = pod["metadata"]["name"]
    containers = [c["name"] for c in pod["spec"]["containers"]]
    # 优先应用容器。容器没有工具时，只在同一个 Pod 的网络命名空间内补测。
    for container in sorted(containers, key=lambda c: c != component):
        cmd = kube + ["exec", name, "-c", container, "--", "sh", "-c", PROBE, "probe", target[0], str(target[1])]
        try:
            out = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, timeout=15)
        except subprocess.TimeoutExpired:
            continue
        result = out.stdout.decode("utf-8", "replace").strip()
        if out.returncode == 0 and result.startswith(("OPEN ", "CLOSED ")):
            return result.startswith("OPEN "), container + " " + result
    return False, "未测到，业务 Pod 中没有可执行探测的容器"


def run(args):
    ee = endpoint(args.ee_host, args.ee_port)
    app = endpoint(*args.relay) if args.relay else ee
    kube = [os.environ.get("KUBECTL", "kubectl"), "--namespace", args.namespace, "--request-timeout=30s"]
    if args.kubeconfig:
        kube += ["--kubeconfig", args.kubeconfig]
    if args.context:
        kube += ["--context", args.context]
    items = inventory(kube, "deployments,statefulsets,daemonsets,replicasets,pods")
    nodes = {o["metadata"]["name"]: o for o in inventory(kube, "nodes")}
    workloads = {o["metadata"]["uid"]: o for o in items if o["kind"] in CONTROLLERS and
                 (uses_database(o["spec"]["template"]["spec"]) or
                  (o["kind"] == "Deployment" and o["metadata"]["name"] == "titan-backup"))}
    if not workloads or not nodes:
        raise ValueError("没有找到连库组件或节点，请核对上下文和命名空间")
    replica_owners = {o["metadata"]["uid"]: owner_uid(o) for o in items if o["kind"] == "ReplicaSet"}

    ok = True
    print("管理机 → 企业版 {}:{}".format(*ee))
    try:
        with socket.create_connection(ee, timeout=6) as conn:
            print("管理机 通，源地址 " + conn.getsockname()[0])
    except OSError as exc:
        print("管理机 不通，{}".format(exc))
        if shutil.which("ip"):
            route = subprocess.run(["ip", "route", "get", ee[0]], stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, timeout=8)
            source = re.search(rb"\bsrc\s+(\S+)", route.stdout)
            if source:
                print("管理机路由选择的源地址 " + source.group(1).decode())
        ok = False

    print("业务 Pod → {} {}:{}".format("管理机中转端口" if args.relay else "企业版", *app))
    required = set()
    for obj in workloads.values():
        spec = obj["spec"]["template"]["spec"]
        candidates = [n for n, node in nodes.items() if candidate_node(node, spec)]
        hostnet = bool(spec.get("hostNetwork"))
        print("{} {}，候选节点 {}".format(obj["metadata"]["name"], "主机网络" if hostnet else "Pod网络",
                                     " ".join(sorted(candidates)) or "无"))
        if obj["spec"].get("replicas", 1) == 0:
            continue
        if not candidates:
            ok = False
        required.update((n, hostnet) for n in candidates)

    for n in sorted({n for n, _ in required}):
        addresses = [a["address"] for a in nodes[n].get("status", {}).get("addresses", []) if a["type"] == "InternalIP"]
        if not addresses:
            raise ValueError("读不到节点 {} 的内部地址".format(n))
        print("候选节点 {} {}".format(n, " ".join(addresses)))

    covered, present, counts, others = set(), set(), {}, []
    for pod in items:
        if pod["kind"] != "Pod" or pod.get("status", {}).get("phase") != "Running" or pod["metadata"].get("deletionTimestamp"):
            continue
        owner = owner_uid(pod)
        uid = replica_owners.get(owner, owner)
        spec = pod["spec"]
        if uid not in workloads and not uses_database(spec):
            others.append(pod)
            continue
        component = workloads[uid]["metadata"]["name"] if uid in workloads else pod["metadata"]["name"]
        node = spec["nodeName"]
        hostnet = bool(spec.get("hostNetwork"))
        counts[uid] = counts.get(uid, 0) + 1
        present.add((node, hostnet))
        success, detail = probe_pod(kube, pod, component, app)
        print("{} {} {} {} {}".format(node, "主机网络" if hostnet else "Pod网络", component, pod["metadata"]["name"], detail))
        if success:
            covered.add((node, hostnet))
        else:
            ok = False
    for uid, obj in workloads.items():
        expected = (obj.get("status", {}).get("desiredNumberScheduled") if obj["kind"] == "DaemonSet"
                    else obj["spec"].get("replicas", 1))
        if expected is None or counts.get(uid, 0) < expected:
            print("{} 业务副本覆盖不完整，已测 {}，期望 {}".format(obj["metadata"]["name"], counts.get(uid, 0), expected))
            ok = False
    # 节点上现在没有连库的 Pod：借这个节点上的其他 Pod 确认节点地址已经放通。
    borrowed = set()
    for node, hostnet in sorted(required - covered - present):
        label = "主机网络" if hostnet else "Pod网络"
        tried = 0
        for pod in others:
            if pod["spec"].get("nodeName") != node or bool(pod["spec"].get("hostNetwork")) != hostnet or tried >= 12:
                continue
            tried += 1
            success, detail = probe_pod(kube, pod, pod["spec"]["containers"][0]["name"], app)
            if "未测到" in detail:
                continue
            print("{} {} 现在没有连库的 Pod，改用其他 Pod {} 测：{}（只说明节点地址{}放通）".format(
                node, label, pod["metadata"]["name"], detail, "已" if success else "没有"))
            if success:
                borrowed.add((node, hostnet))
            else:
                ok = False
            break
    missing = required - covered - borrowed
    for node, hostnet in sorted(missing):
        print("{} {} 未取得成功结果".format(node, "主机网络" if hostnet else "Pod网络"))
    if missing or not covered:
        ok = False
    print("结论：通过。" if ok else "结论：不通过，有不通或未测的业务出口。")
    return 0 if ok else 1


parser = argparse.ArgumentParser(prog="ee_access.sh", description="从管理机和每个实际的连库 Pod 核对 TCP 连接")
parser.add_argument("--relay", nargs=2, metavar=("中转地址", "中转端口"))
parser.add_argument("--kubeconfig")
parser.add_argument("--context", default=os.environ.get("K8S_CONTEXT"))
parser.add_argument("ee_host")
parser.add_argument("ee_port")
parser.add_argument("namespace", nargs="?", default=os.environ.get("K8S_NAMESPACE", "qtsa"))
try:
    sys.exit(run(parser.parse_args()))
except (ValueError, KeyError, TypeError, OSError, subprocess.TimeoutExpired) as exc:
    print("检查失败：{}".format(exc), file=sys.stderr)
    sys.exit(2)
PY
