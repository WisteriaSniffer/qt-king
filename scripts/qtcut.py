#!/usr/bin/env python3
"""青藤 qtsa 切换辅助工具。Python 3.6+，仅使用标准库和 kubectl。"""
import argparse
import base64
import binascii
import contextlib
import csv
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit
import uuid

NS = "qtsa"
FILES = {"titan-java-config": "java.properties", "titan-php-config": "build.properties",
         "patrol-config": "settings.yml"}
ENV_CM = "titan-env"
DB_SECRET = "titan-all-secrets"
AUTH_KEYS = {DB_SECRET: "mysql_passwd", ENV_CM: "titan-env.yml"}
GROUP = "deployments,statefulsets,daemonsets,cronjobs,jobs,hpa,pods,services,endpoints,networkpolicies,pvc"
APP_KINDS = {"Deployment", "StatefulSet", "DaemonSet", "CronJob", "Job", "Pod"}
HOLD = "cutover.qtsa.local/hold"
ALIASES = {"deploy": "deployment", "sts": "statefulset", "ds": "daemonset",
           "cj": "cronjob"}
SOURCE = "ob-svc:2881"
BACKUP = "deployment/titan-backup"
WISTERIA = "deployment/titan-wisteria"
RUNTIME_GROUP = "deployments,statefulsets,daemonsets,replicasets,pods"
JAVA_JSON = "/data/app/titan-config/java.json"
SHARED_JSON = "/data/titan-dfs/titan-backup/java.json"
UPGRADE_JSON = "/data/upgradetool/titan-config/java.json"


class Stop(Exception):
    """需由操作方处理的前提条件。"""


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def sync_directory(directory):
    fd = os.open(str(directory), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(path, value):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(path.parent), delete=False) as f:
        tmp = f.name
        try:
            json.dump(value, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            os.unlink(tmp)
            raise
    try:
        os.replace(tmp, str(path))
        sync_directory(path.parent)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def name(obj):
    return obj["metadata"]["name"]


def ref(obj):
    return obj["kind"].lower() + "/" + name(obj)


def command(argv, input_bytes=None):
    result = subprocess.run(["kubectl"] + argv, input=input_bytes, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        err = result.stderr.decode("utf-8", "replace")
        # 服务端错误有时包含请求中的值。补丁报错仅显示原因类型。
        if "patch" in argv:
            reason = re.search(r"\((Conflict|Invalid|Forbidden|NotFound|Unauthorized)\)", err)
            err = (reason.group(1) if reason else "补丁失败") + "；重新检查对象状态、权限及 kubectl 的 --patch-file 支持。"
        elif "exec" in argv:
            err = "无法在指定容器执行只读检查，请核对容器、读取权限及所需解释器。"
        raise Stop(err.strip() or "kubectl 返回失败")
    return result.stdout.decode("utf-8")


class Cluster:
    def __init__(self, context):
        self.context = context

    def k(self, *args, input_bytes=None):
        argv = ["--context", self.context, "--namespace", NS, "--request-timeout=30s"] + list(args)
        return command(argv) if input_bytes is None else command(argv, input_bytes)

    def get(self, resource):
        return json.loads(self.k("get", resource, "-o", "json"))

    def uid(self):
        return self.get("namespace/" + NS)["metadata"]["uid"]

    def db_cipher(self):
        # 仅返回这一把业务密文键，不导出共享 Secret 的其他值或历史注解。
        fmt = ('go-template={{.metadata.uid}}{{"\\n"}}{{.metadata.resourceVersion}}{{"\\n"}}'
               '{{if .immutable}}true{{else}}false{{end}}{{"\\n"}}{{index .data "mysql_passwd"}}')
        parts = self.k("get", "secret/" + DB_SECRET, "-o", fmt).splitlines()
        if len(parts) != 4 or not all(parts):
            raise Stop("共享 Secret 缺少预期的数据库密文键或元数据。")
        uid, version, immutable, value = parts
        validate_cipher(value)
        return {"kind": "Secret", "metadata": {"name": DB_SECRET, "uid": uid, "resourceVersion": version},
                "immutable": immutable == "true", "data": {"mysql_passwd": value}}

    def patch(self, obj, ops, directory):
        # 校验读取时的版本，避免覆盖检查后其他控制器或操作人员的修改。
        tests = [{"op": "test", "path": "/metadata/resourceVersion",
                  "value": obj["metadata"]["resourceVersion"]}]
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(directory)) as f:
            json.dump(tests + ops, f, ensure_ascii=False)
            f.flush()
            self.k("patch", ref(obj), "--type=json", "--patch-file", f.name, "-o", "name")


def pod_spec(obj):
    spec = obj.get("spec", {})
    if obj["kind"] == "CronJob":
        spec = spec.get("jobTemplate", {}).get("spec", {})
    if obj["kind"] == "Pod":
        return spec
    return spec.get("template", {}).get("spec", {})


def references(obj):
    """只返回引用名称，不返回环境变量值或凭据数据。"""
    p = pod_spec(obj)
    maps, secrets = set(), set()
    for v in p.get("volumes", []):
        sources = [v] + v.get("projected", {}).get("sources", [])
        for source in sources:
            maps.add(source.get("configMap", {}).get("name"))
            sec = source.get("secret", {})
            secrets.add(sec.get("secretName") or sec.get("name"))
    for c in p.get("containers", []) + p.get("initContainers", []):
        for env in c.get("env", []):
            source = env.get("valueFrom", {})
            maps.add(source.get("configMapKeyRef", {}).get("name"))
            secrets.add(source.get("secretKeyRef", {}).get("name"))
        for source in c.get("envFrom", []):
            maps.add(source.get("configMapRef", {}).get("name"))
            secrets.add(source.get("secretRef", {}).get("name"))
    return maps - {None}, secrets - {None}


def backup_consumer(obj):
    if ref(obj) != BACKUP and obj["kind"] != "Pod":
        return False
    spec = pod_spec(obj)
    volume_names = {v["name"] for v in spec.get("volumes", [])
                    if v.get("persistentVolumeClaim", {}).get("claimName") == "titan-dfs"}
    return any(c["name"] == "titan-backup" and any(
        v["name"] in volume_names and v["mountPath"].rstrip("/") == "/data/titan-dfs"
        and not v.get("subPath") and not v.get("subPathExpr") for v in c.get("volumeMounts", []))
        for c in spec.get("containers", []))


def tracked(obj):
    return bool(references(obj)[0].intersection(FILES) or ref(obj) == BACKUP or backup_consumer(obj))


def table(path, columns, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, delimiter="\t", lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)


def backup(dest, include_auth=False, ce_endpoint=None):
    if dest.exists() or not dest.parent.is_dir():
        raise Stop("请给出已有私有父目录下、尚不存在的备份目录。")
    ctx = command(["config", "current-context"]).strip()
    cl = Cluster(ctx)
    ns_uid = cl.uid()
    configs = cl.get("configmaps")["items"]
    objects = cl.get(GROUP)["items"]
    nodes = cl.get("nodes")["items"]
    current = {name(o): o for o in configs if name(o) in FILES}
    for cm, key in FILES.items():
        if key not in current.get(cm, {}).get("data", {}):
            raise Stop("源配置缺失：" + cm + "/" + key)
    source = {cm: current[cm]["data"][key] for cm, key in FILES.items()}
    if ce_endpoint or include_auth:
        require_ce(source, ce_endpoint or os.environ.get("QT_CE_ENDPOINT") or SOURCE)
    host = property_value(source["titan-java-config"], "mysql.ip")
    svc = next((o for o in objects if ref(o) == "service/" + host.split(".")[0]), None)
    old_hosts = {host}
    if svc and svc["spec"].get("clusterIP") not in (None, "", "None"):
        old_hosts.add(svc["spec"]["clusterIP"])

    dest.mkdir(mode=0o700)
    for sub in ("original", "next", "configmaps"):
        (dest / sub).mkdir(mode=0o700)
    for cm, key in FILES.items():
        write_json(dest / "configmaps" / (cm + ".json"), current[cm])
        value = current[cm]["data"][key].encode("utf-8")
        for sub in ("original", "next"):
            (dest / sub / key).write_bytes(value)
    if include_auth:
        env = next((o for o in configs if name(o) == ENV_CM), None)
        if env is None or AUTH_KEYS[ENV_CM] not in env.get("data", {}):
            raise Stop("缺少业务账号所依赖的 titan-env.yml。")
        secret = cl.db_cipher()
        write_json(dest / "auth-before.json", {
            name(o): {"uid": o["metadata"]["uid"], "value": o["data"][AUTH_KEYS[name(o)]]}
            for o in (secret, env)})
    write_json(dest / "objects.json", objects)
    node_rows = [(name(n), ",".join(a["address"] for a in n["status"]["addresses"]
                                    if a["type"] == "InternalIP")) for n in nodes]
    table(dest / "nodes.tsv", ["node", "InternalIP"], sorted(node_rows))
    cm_rows, workloads, credentials = [], [], []
    for o in configs:
        for key, val in o.get("data", {}).items():
            if any(h in val for h in old_hosts):
                cm_rows.append((name(o), key))
    for o in objects:
        if o["kind"] not in APP_KINDS:
            continue
        cm_refs, secret_refs = references(o)
        relevant = sorted(cm_refs.intersection(FILES))
        literal = any(h in json.dumps(pod_spec(o), ensure_ascii=False) for h in old_hosts)
        indirect = SHARED_JSON if backup_consumer(o) else ""
        if relevant or literal or indirect or ref(o) == BACKUP:
            spec = o.get("spec", {})
            if o["kind"] in ("Deployment", "StatefulSet"):
                state = str(spec.get("replicas", 1))
            elif o["kind"] == "CronJob":
                state = "suspend=" + str(spec.get("suspend", False))
            else:
                state = o.get("status", {}).get("phase", "-")
            workloads.append((ref(o), state, ",".join(relevant), str(literal), indirect))
            credentials.extend((ref(o), s) for s in secret_refs)
    table(dest / "workloads.tsv", ["resource", "original_state", "active_config_refs",
                                   "literal_old_host", "indirect_config_file"], sorted(workloads))
    table(dest / "other-config-refs.tsv", ["configmap", "key"], sorted(cm_rows))
    table(dest / "secret-refs.tsv", ["resource", "referenced_secret_name"], sorted(credentials))
    # 写在最后。未完成的备份不会被后续阶段接受。
    write_json(dest / "snapshot.json", {"format": 1, "namespace": NS, "namespaceUID": ns_uid, "dbAuth": include_auth,
                                        "context": ctx, "changeId": uuid.uuid4().hex[:16],
                                        "oldHosts": sorted(old_hosts)})
    print("已保存私有目录 {}。核对 workloads.tsv、other-config-refs.tsv、secret-refs.tsv。".format(dest))


def live_cluster(dest):
    state = read_json(dest / "snapshot.json")
    if state.get("format") != 1 or state.get("namespace") != NS:
        raise Stop("备份格式或命名空间不匹配。")
    cl = Cluster(state["context"])
    if cl.uid() != state["namespaceUID"]:
        raise Stop("qtsa 的 UID 与备份不同，请核对集群。")
    return cl


def report_state(obj):
    kind, spec, status = obj["kind"], obj.get("spec", {}), obj.get("status", {})
    if kind in ("Deployment", "StatefulSet"):
        return "desired={} actual={} ready={}".format(spec.get("replicas", 1),
                status.get("replicas", 0), status.get("readyReplicas", 0))
    if kind == "DaemonSet":
        return "desired={} current={} ready={}".format(status.get("desiredNumberScheduled", 0),
                status.get("currentNumberScheduled", 0), status.get("numberReady", 0))
    if kind == "CronJob":
        return "suspend={} active={}".format(spec.get("suspend", False), len(status.get("active", [])))
    if kind == "Job":
        return "active={} succeeded={} failed={}".format(status.get("active", 0),
                status.get("succeeded", 0), status.get("failed", 0))
    return "{}{}".format(status.get("phase", "-"),
                         " (Terminating)" if obj["metadata"].get("deletionTimestamp") else "")


def relevant_apps(objects):
    return [o for o in objects if o["kind"] in APP_KINDS and tracked(o)]


def status_report(cl):
    items = cl.get(GROUP)["items"]
    for o in sorted(relevant_apps(items), key=ref):
        print(ref(o), report_state(o))
        if ref(o) == BACKUP:
            print("  容器内调度备份和过期表清理，启动时读取共享 java.json。"
                  if backup_consumer(o) else "  共享配置挂载与现场基线不同，请核对该进程。")
    for o in items:
        if o["kind"] == "HorizontalPodAutoscaler":
            target = o["spec"]["scaleTargetRef"]
            print("HPA", name(o), "->", target["kind"] + "/" + target["name"])
        elif o["kind"] == "CronJob" and not references(o)[0].intersection(FILES):
            print("其他定时任务", ref(o), report_state(o))
        elif o["kind"] == "Job" and o.get("status", {}).get("active", 0):
            print("正在执行的 Job", ref(o))
    print("另核对集群外写入、应用队列、数据库会话及最后提交位点。")


def canonical_resource(value):
    parts = value.lower().split("/")
    if len(parts) != 2 or not all(parts):
        raise Stop("资源写成 deployment/名称、statefulset/名称、ds/titan-web 或 cronjob/名称。")
    return ALIASES.get(parts[0], parts[0]) + "/" + parts[1]


def operation(dest, cl, action, resource, execute, direction=None):
    resource = canonical_resource(resource)
    saved = next((o for o in read_json(dest / "objects.json") if ref(o) == resource), None)
    if not saved:
        raise Stop("该资源不在备份中。")
    kind = saved["kind"]
    if kind not in ("Deployment", "StatefulSet", "DaemonSet", "CronJob"):
        raise Stop("该类资源应在自身管理端处理。")
    if kind == "DaemonSet" and resource != "daemonset/titan-web":
        raise Stop("DaemonSet 规则仅适用于已核实的 titan-web。")
    if kind != "CronJob" and not tracked(saved):
        raise Stop("该控制器未引用已核实的青藤配置，请按其自身维护流程处理。")
    obj = cl.get(resource)
    if obj["metadata"]["uid"] != saved["metadata"]["uid"]:
        raise Stop("控制器已重建，请重新核对。")
    if resource == BACKUP:
        if not (backup_consumer(saved) and backup_consumer(obj)):
            raise Stop("备份服务的共享配置挂载与现场基线不同。")
    spec, old = obj["spec"], saved["spec"]
    stopping = action == "stop"
    ops = []
    if kind in ("Deployment", "StatefulSet"):
        original, current = old.get("replicas", 1), spec.get("replicas", 1)
        policy = spec.get("persistentVolumeClaimRetentionPolicy", {})
        if stopping and current and kind == "StatefulSet" and policy.get("whenScaled") == "Delete":
            raise Stop("whenScaled=Delete，缩容可能删除 PVC；请使用应用自身停写方案。")
        if current not in (0, original):
            raise Stop("副本数已漂移，请核对 HPA 或人工变更。")
        target = 0 if stopping else original
        if current != target:
            ops = [{"op": "add", "path": "/spec/replicas", "value": target}]
        detail = "replicas {} -> {}".format(current, target)
    elif kind == "CronJob":
        target = True if stopping else old.get("suspend", False)
        if spec.get("suspend", False) != target:
            if not stopping and "suspend" not in old:
                ops = [{"op": "remove", "path": "/spec/suspend"}]
            else:
                ops = [{"op": "add", "path": "/spec/suspend", "value": target}]
        detail = "suspend -> {}；另检查在途 Job 和补调度".format(target)
    else:
        original = old["template"]["spec"].get("nodeSelector", {})
        selector = spec["template"]["spec"].get("nodeSelector", {})
        if HOLD in original or (HOLD in selector and selector[HOLD] != "yes"):
            raise Stop("维护标签键已被使用，请核对 DaemonSet 原始选择器。")
        path = "/spec/template/spec/nodeSelector"
        child = path + "/" + HOLD.replace("/", "~1")
        if stopping:
            if cl.k("get", "nodes", "-l", HOLD, "-o", "name").strip():
                raise Stop("有节点带维护标签，该条件不能用于停 Web。")
            if HOLD not in selector:
                if "nodeSelector" in spec["template"]["spec"]:
                    ops = [{"op": "add", "path": child, "value": "yes"}]
                else:
                    ops = [{"op": "add", "path": path, "value": {HOLD: "yes"}}]
        elif HOLD in selector:
            remove_path = child
            if len(selector) == 1 and "nodeSelector" not in old["template"]["spec"]:
                remove_path = path
            ops = [{"op": "remove", "path": remove_path}]
        detail = "添加维护节点选择条件" if stopping else "撤销本次维护节点选择条件"
    if not stopping and ops:
        if resource == BACKUP and not direction:
            raise Stop("恢复备份服务时，请用 --direction forward 或 rollback 指定并核对共享配置。")
        if direction:
            desired = direction_config(dest, direction)
            check_published(cl, desired)
            if resource == BACKUP:
                backup_inputs(cl, cl.get(RUNTIME_GROUP)["items"], desired, inspect_backup=False)
        elif (dest / "release.json").is_file():
            # 旧调用未指定方向时，只接受完整的原版本或完整的发布版本。
            check_published(cl, direction_config(dest, "forward"), direction_config(dest, "rollback"))
    label = "已符合" if not ops else ("提交" if execute else "预览")
    if execute and ops:
        cl.patch(obj, ops, dest)
    print(label, resource, detail)


def texts(dest, sub):
    return {cm: (dest / sub / key).read_bytes().decode("utf-8") for cm, key in FILES.items()}


def property_value(data, key):
    pattern = r"^\s*" + re.escape(key) + r"[ \t]*[=:][ \t]*([^\r\n]*)$"
    found = re.findall(pattern, data.replace("\r\n", "\n"), re.M)
    if len(found) != 1:
        raise Stop("请核对属性数量：" + key)
    return found[0].strip().strip('"').strip("'")


def patrol_field(data):
    # 只识别现场的嵌套 YAML 标量。复杂 YAML 须经产品发布流程核对。
    parents, values = [], []
    for index, line in enumerate(data.splitlines()):
        m = re.match(r"^( *)([\w.-]+):(?: +(.*)|\s*)$", line)
        if not m:
            continue
        spaces, key, value = m.groups()
        depth = len(spaces)
        while parents and parents[-1][0] >= depth:
            parents.pop()
        path = [p[1] for p in parents] + [key]
        value = (value or "").strip()
        if path == ["application", "mysqlConfig", "addr"]:
            values.append((index, re.split(r"\s+#", value)[0].strip().strip('"').strip("'")))
        if not value or value.startswith("#"):
            parents.append((depth, key))
    if len(values) != 1:
        raise Stop("无法唯一定位 settings.yml 的 application.mysqlConfig.addr。")
    return values[0]


def endpoint(dest, vip, port):
    bare = vip.strip("[]")
    try:
        ip = ipaddress.ip_address(bare)
        host_port = "[{}]:{}".format(bare, port) if ip.version == 6 else "{}:{}".format(bare, port)
    except ValueError:
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?", bare):
            raise Stop("VIP 请填写 IP 或 DNS 名称，端口使用 --port 指定。")
        host_port = "{}:{}".format(bare, port)
    original = read_json(dest / "configmaps" / "titan-java-config.json")["data"][FILES["titan-java-config"]]
    old_hosts = {host.lower() for host in read_json(dest / "snapshot.json")["oldHosts"]}
    if not 1 <= port <= 65535 or (bare.lower() in old_hosts and str(port) == property_value(original, "mysql.port")):
        raise Stop("请核对外部主机名和 SQL 端口。")
    return bare, host_port


def expected_properties(dest, vip, port):
    bare, host_port = endpoint(dest, vip, port)
    expected = {"titan-java-config": {"mysql.ip": bare, "mysql.port": str(port), "mysql.clusterNodes": host_port},
                "titan-php-config": {}}
    for prefix in ("db.web.", "db.agent_monitor."):
        expected["titan-php-config"].update({prefix + "ip": bare, prefix + "port": str(port)})
    return host_port, expected


def patrol_endpoint(data):
    _, addr = patrol_field(data)
    # 部分发布包把地址写成 Go MySQL DSN，先取 tcp(...) 的单个端点。
    tcp = re.fullmatch(r"(?:[^/]*@)?tcp\(([^()]+)\)(?:/.*)?", addr)
    if tcp:
        addr = tcp[1]
    try:
        parsed = urlsplit(addr if "://" in addr else "//" + addr)
        if parsed.hostname and parsed.port:
            host = "[{}]".format(parsed.hostname) if ":" in parsed.hostname else parsed.hostname
            return "{}:{}".format(host, parsed.port)
    except ValueError:
        pass
    raise Stop("无法识别巡检的单个主机和端口，请核对 settings.yml。")


def patrol_template(dest, source, output, vip, port, rendered=False, direction="forward"):
    """核对落盘的交付件，仅为已识别的信创模板生成新文件。"""
    if direction == "rollback":
        if vip is not None or port is not None or output:
            raise Stop("回退时请提供已保存的原发布模板或渲染结果，脚本从原始快照核对地址。")
        host_port = patrol_endpoint(direction_config(dest, direction)["patrol-config"])
        port = int(host_port.rsplit(":", 1)[1])
    else:
        if not vip or port is None:
            raise Stop("正向巡检模板检查需要 --vip 和 --port。")
        _, host_port = endpoint(dest, vip, port)
    contents = source.read_bytes().decode("utf-8")
    if rendered:
        if output:
            raise Stop("--rendered 只核对已渲染的 settings.yml。")
        if patrol_endpoint(contents) != host_port.lower():
            raise Stop("交付包渲染出的巡检地址与所选方向不符。")
        print("已核对交付包渲染的巡检地址", host_port)
        return

    # 升级模板内既有 Ansible 指令，又有保留给 dockerize 的表达式。
    # 仅替换本版信创分支专用的两处赋值，并验证 settings.yml 确实引用它们。
    lines = contents.splitlines(True)
    settings = [i for i, line in enumerate(lines) if re.fullmatch(r"  settings\.yml: *\|[-+]? *", line.rstrip("\r\n"))]
    if len(settings) != 1:
        raise Stop("未识别 patrol-config 的 settings.yml 模板，请核对新版交付件。")
    body = []
    for line in lines[settings[0] + 1:]:
        if re.match(r"^ {0,2}[\w.-]+:", line):
            break
        body.append(line)
    _, addr = patrol_field("".join(body))
    if not re.fullmatch(r"\[%\s*mysqlname\s*%\]:\[%\s*mysqlport\s*%\]", addr):
        raise Stop("巡检地址模板表达式已改变，请核对交付源并使用 --rendered 验证渲染结果。")
    header = lines[:next((i for i, l in enumerate(lines) if l.startswith("apiVersion:")), 0)]
    begins = [i for i, l in enumerate(header) if re.fullmatch(
        r"""[ \t]*{%\s*if\s+itai\s*==\s*true\s+or\s+itai\s*==\s*["']true["']\s*%}[ \t]*""", l.rstrip("\r\n"))]
    if len(begins) != 1:
        raise Stop("未识别唯一的信创模板分支。")
    start = begins[0] + 1
    end = next((i for i in range(start, len(header)) if re.match(r"^\s*{%\s*(if|elif|else|endif)\b", header[i])), None)
    if end is None or not re.fullmatch(r"\s*{%\s*else\s*%}\s*", header[end]):
        raise Stop("信创模板条件结构已变更，请使用供应商发布源适配。")
    # IPv6 端点需要方括号。这里只修改巡检模板，用于设置 addr 的 host:port。
    host_literal = host_port.rsplit(":", 1)[0]
    original = patrol_endpoint(direction_config(dest, "rollback")["patrol-config"])
    original_host, original_port = original.rsplit(":", 1)
    pairs = [("mysqlname", {original_host}, host_literal), ("mysqlport", {original_port}, str(port))]
    for key, originals, wanted in pairs:
        value = r'"([^"]+)"' if key == "mysqlname" else r"([0-9]+)"
        pattern = r"^\s*{%\s*set\s+" + key + r"\s*=\s*" + value + r"\s*%}\s*$"
        hits = [(i, re.match(pattern, lines[i])) for i in range(start, end)]
        hits = [(i, m) for i, m in hits if m]
        if len(hits) != 1:
            raise Stop("巡检模板赋值缺失或重复：" + key)
        i, m = hits[0]
        if m[1] != wanted:
            if not output or m[1] not in originals:
                raise Stop("巡检模板的 " + key + " 与目标不符，请核对源文件或生成候选文件。")
            lines[i] = lines[i][:m.start(1)] + wanted + lines[i][m.end(1):]
    if output:
        data = "".join(lines).encode("utf-8")
        if source.resolve() == output.resolve():
            raise Stop("候选输出需使用与输入不同的文件名。")
        with tempfile.NamedTemporaryFile(dir=str(output.parent)) as tmp:
            tmp.write(data)
            tmp.flush()
            try:
                os.link(tmp.name, str(output))
            except FileExistsError:
                if output.read_bytes() != data:
                    raise Stop("输出文件已有其他内容，请选用新的文件名。")
        print("已生成本地巡检发布模板", output)
    else:
        print("已核对巡检模板的信创分支", host_port)


def validate_next(dest, vip, port, data=None):
    host_port, expected = expected_properties(dest, vip, port)
    if data is None:
        data = texts(dest, "next")
    java = data["titan-java-config"]
    original_java = read_json(dest / "configmaps" / "titan-java-config.json")["data"]["java.properties"]
    checks = [(java, "mysql.type", "oceanbase"), (java, "mysql.cluster", property_value(original_java, "mysql.cluster"))]
    for cm, fields in expected.items():
        checks.extend((data[cm], key, value) for key, value in fields.items())
    failed = [key for content, key, required in checks if property_value(content, key) != required]
    if patrol_endpoint(data["patrol-config"]) != host_port.lower():
        failed.append("application.mysqlConfig.addr")
    if failed:
        raise Stop("以下字段与指定目标不一致：" + ", ".join(failed))
    print("已核对三份文件中的目标地址和端口；账号模板、权限、TLS 与数据须另行验证。")
    return data


def prepare(dest, vip, port):
    host_port, expected = expected_properties(dest, vip, port)
    data = texts(dest, "next")
    for cm, fields in expected.items():
        original = read_json(dest / "configmaps" / (cm + ".json"))["data"][FILES[cm]]
        for key, new in fields.items():
            old = property_value(original, key)
            current = property_value(data[cm], key)
            if current == new:
                continue
            if current != old:
                raise Stop("next 中该字段已被手动改为第三个值：" + key)
            pattern = (r"(?m)^([ \t]*" + re.escape(key) + r"[ \t]*[=:][ \t]*[\"']?)"
                       + re.escape(old) + r"([\"']?[ \t]*\r?)$")
            data[cm], count = re.subn(pattern, lambda m: m[1] + new + m[2], data[cm])
            if count != 1:
                raise Stop("无法保留原属性格式，请手动编辑：" + key)
    lines = data["patrol-config"].splitlines(True)
    index, addr = patrol_field(data["patrol-config"])
    saved = read_json(dest / "configmaps" / "patrol-config.json")["data"][FILES["patrol-config"]]
    _, original_addr = patrol_field(saved)
    if addr == original_addr:
        old = patrol_endpoint(saved)
        pattern = r"(?<![\w.:\[\]-])" + re.escape(old) + r"(?![\w.:\[\]-])"
        new_addr, count = re.subn(pattern, lambda _: host_port, addr, flags=re.I)
        if count != 1:
            raise Stop("无法唯一替换巡检原端点，请核对快照中的地址。")
        # 同一行的注释或其他 YAML 字段可能也引用原地址。
        lines[index] = lines[index].replace(original_addr, new_addr, 1)
        data["patrol-config"] = "".join(lines)
    elif patrol_endpoint(data["patrol-config"]) != host_port.lower():
        raise Stop("next 中巡检地址已被改为第三个值。")
    validate_next(dest, vip, port, data)
    for cm, key in FILES.items():
        path = dest / "next" / key
        value = data[cm].encode("utf-8")
        if path.read_bytes() == value:
            continue
        with tempfile.NamedTemporaryFile(dir=str(path.parent), delete=False) as f:
            f.write(value)
            tmp = f.name
        os.replace(tmp, str(path))
    print("已准备本地 next/。仅替换七个 properties 地址字段及巡检端点，凭据请另外核对。")


def outstanding(obj):
    kind, spec, st = obj["kind"], obj.get("spec", {}), obj.get("status", {})
    if kind in ("StatefulSet", "Deployment"):
        return bool(spec.get("replicas", 1) or st.get("replicas", 0))
    if kind == "DaemonSet":
        return bool(st.get("desiredNumberScheduled", 0) or st.get("currentNumberScheduled", 0))
    if kind == "Pod":
        return st.get("phase") not in ("Succeeded", "Failed")
    if kind == "CronJob":
        return not spec.get("suspend", False) or bool(st.get("active"))
    done = any(c["type"] in ("Complete", "Failed") and c["status"] == "True" for c in st.get("conditions", []))
    return bool(st.get("active", 0)) or (not done and not spec.get("suspend", False))


def validate_cipher(value):
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error):
        raise Stop("需要 Kubernetes data.mysql_passwd 格式的有效 Base64。")
    if not raw or base64.b64encode(raw).decode("ascii") != value:
        raise Stop("数据库密文键为空或编码不规范。")


def login_env(text, wanted=None):
    """只读写单文档块映射中的顶层 mysql_username，其他内容按原字节保留。"""
    lines = text.splitlines(True)
    if not any(re.match(r"^[\w.-]+:", l) for l in lines):
        raise Stop("无法识别 titan-env.yml 的顶层映射。")
    first_content = next((i for i, line in enumerate(lines) if line.strip() and not line.lstrip().startswith("#")), None)
    if any(line.strip() == "---" and i != first_content for i, line in enumerate(lines)):
        raise Stop("多文档 titan-env.yml 请由产品发布源处理。")
    indices = [i for i, line in enumerate(lines)
               if re.match(r"""^(?:mysql_username|'mysql_username'|"mysql_username")\s*:""", line)]
    if len(indices) > 1:
        raise Stop("titan-env 中 mysql_username 重复。")
    ending = "\r\n" if "\r\n" in text else "\n"
    current = None
    if indices:
        i = indices[0]
        old = lines[i].rstrip("\r\n")
        m = re.fullmatch(r"""(.*?:[ \t]*)(['"]?)([A-Za-z0-9_.@#$%+-]*)\2([ \t]*(?:[ \t]#.*)?)""", old)
        if not m:
            raise Stop("mysql_username 值需要由该版本发布源解析。")
        current = m[3]
    if wanted is None:
        return current or "root@qt"
    if not re.fullmatch(r"[A-Za-z0-9_.$%+-]+@[A-Za-z0-9_.-]+(?:#[A-Za-z0-9_.-]+)?", wanted):
        raise Stop("请使用目标 DBA 验证的 用户@租户 或 用户@租户#集群 登录名。")
    if wanted == (current or "root@qt"):
        return text
    if indices:
        lines[i] = m[1] + json.dumps(wanted) + m[4] + lines[i][len(old):]
    else:
        pos = next((i for i, line in enumerate(lines) if line.strip() == "..."), len(lines))
        prefix = ending if pos and not lines[pos-1].endswith("\n") else ""
        lines.insert(pos, prefix + "mysql_username: " + json.dumps(wanted) + ending)
    return "".join(lines)


def prepare_auth(dest, login, cipher_file):
    if not read_json(dest / "snapshot.json").get("dbAuth"):
        raise Stop("此快照未备份账号与密文键，请在变更前用 backup --with-db-auth 建立快照。")
    if (dest / "release.json").exists():
        raise Stop("已锁定发布版本，凭据不能在本次发布中途更换。")
    if not cipher_file.is_file() or cipher_file.stat().st_mode & 0o077:
        raise Stop("请使用仅属主可读的数据库密文键文件。")
    value = cipher_file.read_text(encoding="ascii").rstrip("\r\n")
    validate_cipher(value)
    before = read_json(dest / "auth-before.json")
    env = login_env(before[ENV_CM]["value"], login)
    write_json(dest / "auth-next.json", {DB_SECRET: value, ENV_CM: env})
    print("已在私有目录准备目标登录名和数据库密文键。密文格式及目标登录需在隔离环境验证。")


def staged_auth(dest):
    if not read_json(dest / "snapshot.json").get("dbAuth"):
        return {}
    path = dest / "auth-next.json"
    if not path.is_file():
        raise Stop("此次快照包含凭据管理，请先执行 prepare-auth。")
    values = read_json(path)
    if set(values) != set(AUTH_KEYS):
        raise Stop("准备的账号与密文键不完整。")
    validate_cipher(values[DB_SECRET])
    before = read_json(dest / "auth-before.json")[ENV_CM]["value"]
    if login_env(before, login_env(values[ENV_CM])) != values[ENV_CM]:
        raise Stop("titan-env 候选中还有登录名以外的差异。")
    return values


def stopped_writers(cl):
    active = [ref(o) for o in relevant_apps(cl.get(GROUP)["items"]) if outstanding(o)]
    if active:
        raise Stop("仍有运行的业务对象或未暂停的任务：" + ", ".join(sorted(active)))


def publish(dest, cl, action, candidate, execute, mode, fenced, hook_held=False, auth_rollout=False,
            before_patches=None):
    forward = action == "apply-config"
    release_path = dest / "release.json"
    before = {}
    live = {}
    for cm, key in FILES.items():
        saved = read_json(dest / "configmaps" / (cm + ".json"))
        before[cm] = saved["data"][key]
        if forward and (dest / "original" / key).read_bytes() != before[cm].encode("utf-8"):
            raise Stop("原始配置副本与备份资源不一致：" + cm)
        live[cm] = cl.get("configmap/" + cm)
        if live[cm]["metadata"]["uid"] != saved["metadata"]["uid"]:
            raise Stop("活动 ConfigMap 已重建：" + cm)
    released = read_json(release_path) if release_path.exists() else None
    keys = dict(FILES)
    if read_json(dest / "snapshot.json").get("dbAuth"):
        snapshot = read_json(dest / "auth-before.json")
        if forward:
            candidate = dict(candidate, **staged_auth(dest))
        for key in AUTH_KEYS:
            before[key] = snapshot[key]["value"]
            live[key] = cl.db_cipher() if key == DB_SECRET else cl.get("configmap/" + key)
            if live[key]["metadata"]["uid"] != snapshot[key]["uid"]:
                raise Stop("账号配置对象已重建：" + key)
        keys.update(AUTH_KEYS)
    if released is not None:
        if set(released) != set(keys) or (forward and candidate != released):
            raise Stop("此次快照已锁定发布版本；请使用相同版本重试或按手册另行制定变更。")
    elif forward:
        released = candidate
    else:
        raise Stop("该备份没有记录脚本发布的版本。人工发布请用原发布系统恢复。")
    desired = released if forward else before
    pending = []
    for cm, key in keys.items():
        current = live[cm].get("data", {}).get(key)
        if current == desired[cm]:
            continue
        if current not in (before[cm], released[cm]):
            raise Stop("活动文件有第三方改动，已停止：" + cm + "/" + key)
        if live[cm].get("immutable"):
            raise Stop("不可变的配置对象须由原发布系统处理：" + cm)
        pending.append(cm)
    print(("切到企业版" if forward else "恢复原配置") + "；待更新：" + (", ".join(pending) or "无"))
    if not pending or not execute:
        return
    if ENV_CM in keys and before[ENV_CM] != released[ENV_CM] and not hook_held:
        raise Stop("本次会更新 titan-env。先确认产品钩子及排队升级已受控，再传 --env-hook-held。")
    if mode == "keep-replicas" and any(before[k] != released[k] for k in AUTH_KEYS if k in keys) and not auth_rollout:
        raise Stop("保留副本数并更换凭据需先演练混合配置期间的认证、连接池和流量隔离，再传 --credential-rollout-tested。")
    if mode == "stopped":
        stopped_writers(cl)
    if not fenced:
        raise Stop("先确认集群内外业务写隔离及最后提交的数据已对齐，再传 --writers-fenced。")
    if forward and not release_path.exists():
        write_json(release_path, released)
    if before_patches:
        before_patches(pending)
    for cm in pending:
        if mode == "stopped":
            stopped_writers(cl)
        key = keys[cm]
        cl.patch(live[cm], [{"op": "replace", "path": "/data/" + key, "value": desired[cm]}], dest)
        print("已更新", cm + "/" + key, flush=True)
    if mode == "stopped":
        stopped_writers(cl)
    if ENV_CM in pending:
        print("已提交 titan-env。恢复应用前核对部署钩子的队列、日志、工作负载及源库写隔离。")


def direction_config(dest, direction):
    if direction == "rollback":
        values = {cm: read_json(dest / "configmaps" / (cm + ".json"))["data"][key] for cm, key in FILES.items()}
        if read_json(dest / "snapshot.json").get("dbAuth"):
            values.update({k: v["value"] for k,v in read_json(dest / "auth-before.json").items()})
        return values
    if not (dest / "release.json").is_file():
        raise Stop("缺少本次发布记录 release.json。")
    return read_json(dest / "release.json")


def check_published(cl, desired, *alternatives):
    candidates = (desired,) + alternatives
    for cm, key in FILES.items():
        current = cl.get("configmap/" + cm)
        value = current.get("data", {}).get(key)
        candidates = [candidate for candidate in candidates if candidate[cm] == value]
        if not candidates:
            raise Stop("三份活动配置尚未全部切至所选方向，请先核对 " + cm)
    check_auth(cl, *candidates)


def check_auth(cl, desired, *alternatives):
    if DB_SECRET in desired:
        value = cl.db_cipher()["data"]["mysql_passwd"]
        candidates = [c for c in (desired,) + alternatives if c[DB_SECRET] == value]
        if not candidates:
            raise Stop("当前数据库密文键与所选发布版本不符。")
        actual = login_env(cl.get("configmap/" + ENV_CM)["data"]["titan-env.yml"])
        if not any(actual == login_env(c[ENV_CM]) for c in candidates):
            raise Stop("当前业务数据库登录名与所选发布版本不符。")


def db_fields(data):
    java = [property_value(data["titan-java-config"], "mysql." + k) for k in ("ip", "port", "clusterNodes")]
    web = [property_value(data["titan-php-config"], "db." + k) for k in
           ("web.ip", "web.port", "agent_monitor.ip", "agent_monitor.port")]
    return java, web, patrol_endpoint(data["patrol-config"])


def require_ce(data, ce_endpoint):
    host, sep, port = ce_endpoint.rpartition(":")
    if not sep or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise Stop("CE 业务地址须为 主机:端口。")
    bare = host.strip("[]")
    if db_fields(data) != ([bare, port, ce_endpoint], [bare, port, bare, port], ce_endpoint.lower()):
        raise Stop("三个配置未全部指向指定的 CE 业务地址 {}，拒绝作为 CE 基线或刷新来源。".format(ce_endpoint))


def controller_uid(obj):
    return next((r["uid"] for r in obj["metadata"].get("ownerReferences", []) if r.get("controller")), None)


def ready_pods(items, controller):
    kind, spec, status = controller["kind"], controller["spec"], controller.get("status", {})
    uid = controller["metadata"]["uid"]
    owners = ({o["metadata"]["uid"] for o in items if o["kind"] == "ReplicaSet" and controller_uid(o) == uid}
              if kind == "Deployment" else {uid})
    pods = [o for o in items if o["kind"] == "Pod" and controller_uid(o) in owners and
            o.get("status", {}).get("phase") not in ("Failed", "Succeeded")]
    desired = status.get("desiredNumberScheduled") if kind == "DaemonSet" else spec.get("replicas", 1)
    updated = status.get("updatedNumberScheduled" if kind == "DaemonSet" else "updatedReplicas", 0)
    settled = status.get("observedGeneration", 0) >= controller["metadata"].get("generation", 1)
    if not settled or desired is None or updated != desired or len(pods) != desired:
        raise Stop(ref(controller) + " 正在收敛或副本清单不完整，请等待后复核。")
    for pod in pods:
        if pod["metadata"].get("deletionTimestamp") or not any(c["type"] == "Ready" and c["status"] == "True"
                for c in pod.get("status", {}).get("conditions", [])):
            raise Stop(ref(pod) + " 正在终止或尚未 Ready。")
    return sorted(pods, key=name)


def runtime_topology(items, resources):
    """只比较本次核对的控制器和容器，忽略集群中无关对象的更新。"""
    result = {}
    for obj in items:
        if ref(obj) in resources:
            identities = []
            for pod in ready_pods(items, obj):
                containers = sorted((s["name"], s.get("containerID"), s.get("restartCount"))
                                    for s in pod["status"].get("containerStatuses", []))
                identities.append((pod["metadata"]["uid"], containers))
            result[ref(obj)] = (obj["metadata"]["uid"], obj["metadata"].get("generation"), identities)
    return result


# 兼容现场容器的 Python 2/3。探针只返回匹配结果、文件时间和进程先后关系。
JAVA_PROBE = """import json, os, sys
path, expected, mode = sys.argv[1:]
with open(path) as f:
    data = json.load(f)["mysql"]
    stamp = os.fstat(f.fileno()).st_mtime
nodes = data.get("clusterNodes")
if isinstance(nodes, list):
    nodes = ",".join(nodes)
actual = [str(data["ip"]), str(data["port"]), str(nodes)]
wanted = json.loads(expected)
if len(wanted) == 4:
    actual.append(data.get("username"))
after = None
if mode == "scheduler":
    starts = []
    with open("/proc/stat") as f:
        boot = next(int(l.split()[1]) for l in f if l.startswith("btime "))
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open("/proc/" + pid + "/cmdline", "rb") as f:
                args = f.read().split(b"\\x00")
            if not args or not os.path.basename(args[0]).startswith(b"python") or not any(
                    os.path.basename(a) == b"schedule.py" for a in args[1:]):
                continue
            with open("/proc/" + pid + "/stat") as f:
                ticks = int(f.read().rsplit(")", 1)[1].split()[19])
            starts.append(boot + float(ticks) / os.sysconf("SC_CLK_TCK"))
        except (OSError, IOError):
            continue
    after = len(starts) == 1 and starts[0] > stamp
print(json.dumps([actual == wanted, int(stamp * 1000000), after]))
"""


def java_file(cl, pod, container, path, expected, scheduler=False):
    try:
        raw = cl.k("exec", name(pod), "-c", container, "--", "python", "-B", "-c", JAVA_PROBE,
                   path, json.dumps(expected), "scheduler" if scheduler else "file")
        matches, stamp, after = json.loads(raw)
    except (Stop, ValueError):
        raise Stop("{} 容器 {} 无法读取预期的数据库配置或进程信息：{}".format(ref(pod), container, path))
    if matches is not True:
        raise Stop("{} {} 的数据库连接字段与所选方向不一致。".format(ref(pod), path))
    if scheduler and after is not True:
        msg = ref(pod) + " 无法确认唯一的 schedule.py 进程在共享文件最后写入后启动。请核对任务记录与数据库会话。"
        if scheduler == "baseline":
            print("基线待核实：", msg)
        else:
            raise Stop(msg)
    return stamp


def backup_inputs(cl, items, desired, inspect_backup=True, scheduler=False):
    controllers = {ref(o): o for o in items if o["kind"] == "Deployment"}
    if WISTERIA not in controllers or BACKUP not in controllers or not backup_consumer(controllers[BACKUP]):
        raise Stop("未找到现场的 Wisteria 和备份服务共享卷拓扑，请重新盘点。")
    expected = db_fields(desired)[0]
    if ENV_CM in desired:
        expected.append(login_env(desired[ENV_CM]))
    writers = ready_pods(items, controllers[WISTERIA])
    if not writers:
        raise Stop("没有运行中的 Wisteria 副本可核对共享文件。")
    stamps = set()
    for pod in writers:
        java_file(cl, pod, "titan-wisteria", JAVA_JSON, expected)
        if scheduler:
            java_file(cl, pod, "titan-wisteria", UPGRADE_JSON, expected)
        stamps.add(java_file(cl, pod, "titan-wisteria", SHARED_JSON, expected))
    print("Wisteria 运行文件与共享文件地址已核对，副本数", len(writers))
    if inspect_backup:
        readers = ready_pods(items, controllers[BACKUP])
        if not readers:
            raise Stop("备份服务当前停用，无法核对其挂载文件与进程。")
        for pod in readers:
            if not backup_consumer(pod):
                raise Stop(ref(pod) + " 的共享卷挂载已变化。")
            stamps.add(java_file(cl, pod, "titan-backup", SHARED_JSON, expected, scheduler))
    if len(stamps) != 1:
        raise Stop("各副本读取到的共享文件修改时间不一致，请待复制完成后复核。")
    checked = {WISTERIA, BACKUP} if inspect_backup else {WISTERIA}
    if runtime_topology(items, checked) != runtime_topology(cl.get(RUNTIME_GROUP)["items"], checked):
        raise Stop("读取共享文件期间相关 Pod 或容器已更替，请待稳定后重新核对。")
    return stamps.pop()


PHP_PROBE = r"""$d=json_decode(file_get_contents("/data/app/www/titan-web/conf/build.json"),true);
$wanted=json_decode($argv[1],true);
$out=array(); foreach (array("web","agent_monitor") as $k) {
  foreach (array("ip","port") as $f) { if (!isset($d["db"][$k][$f])) exit(2); $out[]=(string)$d["db"][$k][$f]; }
} if (count($wanted)==6) { foreach (array("web","agent_monitor") as $k) {
  if (!isset($d["db"][$k]["user"])) exit(2); $out[]=$d["db"][$k]["user"];
} } echo ($out === $wanted) ? "ok" : "mismatch";"""

# 巡检镜像使用 awk 从已渲染的 YAML 识别 application.mysqlConfig.addr。
PATROL_PROBE = r"""
/^[ ]*[A-Za-z0-9_.-]+:/ {
    line=$0; indent=match(line,/[^ ]/)-1; sub(/^ */, "", line);
    key=line; sub(/:.*/, "", key);
    while (level>0 && depths[level]>=indent) level--;
    level++; depths[level]=indent; keys[level]=key;
    if (wanted_login!="" && level==3 && keys[1]=="application" && keys[2]=="mysqlConfig" && (key=="user" || key=="username")) {
        logins++; sub(/^[^:]*:[ ]*/, "", line); sub(/[ \t]+#.*/, "", line);
        gsub(/^[ \t\042\047]+|[ \t\r\042\047]+$/, "", line); if (line==wanted_login) matched_login++;
    }
    if (level==3 && keys[1]=="application" && keys[2]=="mysqlConfig" && key=="addr") {
        count++; sub(/^[^:]*:[ ]*/, "", line); sub(/[ \t]+#.*/, "", line);
        gsub(/^[ \t\042\047]+|[ \t\r\042\047]+$/, "", line);
        if (line ~ /(^|@)tcp\(/) {sub(/^.*tcp\(/, "", line); sub(/\).*/, "", line)}
        else {sub(/^[A-Za-z]+:\/\//, "", line); sub(/\/.*/, "", line); sub(/^.*@/, "", line)}
        if (tolower(line)==tolower(wanted)) ok++
    }
}
END {print (count==1 && ok==1 && (wanted_login=="" || (logins==1 && matched_login==1))) ? "ok" : "mismatch"}
"""


# MSS 镜像提供 BusyBox awk。逐个处理 JSON token，限定为顶层 mysql 对象的直接字段。
MSS_PROBE = r"""
function fail() {bad=1; exit}
function consume(t,    at,val,tag) {
    if (!depth) {
        if (opened || t!="{") fail()
        opened=1; depth=1; kind[1]="{"; state[1]="first"; path[1]="root"; return
    }
    if (t=="}" || t=="]") {
        if ((t=="}")!=(kind[depth]=="{") || (state[depth]!="first" && state[depth]!="comma")) fail()
        depth--; return
    }
    if (state[depth]=="comma") {
        if (t!=",") fail()
        state[depth]="next"; return
    }
    if (kind[depth]=="{" && (state[depth]=="first" || state[depth]=="next")) {
        if (substr(t,1,1)!="\"") fail()
        key[depth]=substr(t,2,length(t)-2); state[depth]="colon"; return
    }
    if (state[depth]=="colon") {
        if (t!=":") fail()
        state[depth]="value"; return
    }
    if (t==":" || t==",") fail()
    state[depth]="comma"; at=path[depth]; tag=""
    if (at=="root" && key[depth]=="mysql") {
        if (++roots!=1 || t!="{") fail()
        tag="mysql"
    } else if (at=="mysql" && key[depth] ~ /^(ip|port|clusterNodes|username)$/) {
        tag=key[depth]
        if (++seen[tag]!=1) fail()
        if (tag=="clusterNodes" && t=="[") tag="nodes"
        else {
            if (substr(t,1,1)=="\"") val=substr(t,2,length(t)-2)
            else if (tag=="port" && t ~ /^[0-9]+$/) val=t
            else fail()
            field[tag]=val; tag=""
        }
    } else if (at=="nodes") {
        if (++nodes!=1 || substr(t,1,1)!="\"") fail()
        field["clusterNodes"]=substr(t,2,length(t)-2)
    }
    if (t=="{" || t=="[") {
        depth++; kind[depth]=t; state[depth]="first"; path[depth]=tag
    }
}
{
    rest=$0
    while (length(rest)) {
        if (sub(/^[ \t\r]+/,"",rest)) continue
        if (!match(rest,/^("([^"\\]|\\.)*"|[][{}:,]|true|false|null|-?[0-9]+([.][0-9]+)?([Ee][-+]?[0-9]+)?)/)) fail()
        tok=substr(rest,1,RLENGTH); rest=substr(rest,RLENGTH+1); consume(tok)
    }
}
END {print (!bad && !depth && roots==1 && field["ip"]==ip && field["port"]==port &&
            field["clusterNodes"]==eps && (wanted_login=="" || field["username"]==wanted_login)) ? "ok" : "mismatch"}
"""


def check_active_fields(cl, expected):
    current = {cm: cl.get("configmap/" + cm)["data"][key] for cm, key in FILES.items()}
    for label, got, wanted in zip(("titan-java-config", "titan-php-config", "patrol-config"),
                                  db_fields(current), expected):
        if got != wanted:
            raise Stop("活动配置的数据库地址与所选方向不符：" + label)


def verify_runtime(dest, cl, direction, stage, desired=None):
    if desired is None:
        desired = direction_config(dest, direction)
    if stage == "baseline" and direction != "rollback":
        raise Stop("取证基线请指定 --direction rollback。正式验收使用 --stage all。")
    expected = db_fields(desired)
    check_active_fields(cl, expected)
    check_auth(cl, desired)
    java, web, patrol = db_fields(desired)
    login_args = []
    if ENV_CM in desired:
        login = login_env(desired[ENV_CM])
        java.append(login)
        web.extend((login, login))
        login_args = ["-v", "wanted_login=" + login]
    items = cl.get(RUNTIME_GROUP)["items"]
    if stage == "backup-inputs":
        backup_inputs(cl, items, desired)
        check_active_fields(cl, expected)
        check_auth(cl, desired)
        print("已核对备份输入文件。进程加载时序在完整验收时核对。")
        return
    kinds = ("Deployment", "StatefulSet", "DaemonSet")
    live = {ref(o): o for o in items if o["kind"] in kinds and tracked(o)}
    original = {ref(o): o for o in read_json(dest / "objects.json") if o["kind"] in kinds and tracked(o)}
    missing = sorted(set(original) - set(live))
    if missing:
        raise Stop("下列原有组件缺失或配置引用已变化：" + ", ".join(missing))
    backup_inputs(cl, items, desired, scheduler="baseline" if stage == "baseline" else True)
    for resource, obj in sorted(live.items()):
        if resource in (BACKUP, WISTERIA):
            continue
        pods = ready_pods(items, obj)
        if resource in original and not pods:
            saved = original[resource]
            previous = (saved.get("status", {}).get("desiredNumberScheduled", 0) if saved["kind"] == "DaemonSet"
                        else saved["spec"].get("replicas", 1))
            if previous:
                raise Stop(resource + " 在基线中有副本，当前没有运行副本可验收。")
        for pod in pods:
            component = name(obj)
            if resource == "daemonset/titan-web":
                result = cl.k("exec", name(pod), "-c", component, "--", "/usr/local/php/bin/php", "-r",
                              PHP_PROBE, "--", json.dumps(web))
            elif resource == "deployment/titan-patrol":
                result = cl.k("exec", name(pod), "-c", component, "--", "awk", "-v", "wanted=" + patrol,
                              *login_args, PATROL_PROBE, "/data/app/titan-go-patrol/config/settings.yml")
                if result.strip() == "ok":
                    try:
                        result = cl.k("exec", name(pod), "-c", "titan-mss-connector", "--", "awk",
                                      "-v", "ip=" + java[0], "-v", "port=" + java[1], "-v", "eps=" + java[2],
                                      *login_args, MSS_PROBE, JAVA_JSON)
                    except Stop:
                        raise Stop(ref(pod) + " 无法读取 titan-mss-connector 的 " + JAVA_JSON)
                    if result.strip() != "ok":
                        raise Stop(ref(pod) + " 的 titan-mss-connector 运行连接字段与所选方向不符。")
            elif "titan-java-config" in references(obj)[0]:
                java_file(cl, pod, component, JAVA_JSON, java)
                continue
            else:
                raise Stop("该工作负载的运行文件需另行核对：" + resource)
            if result.strip() != "ok":
                raise Stop(ref(pod) + " 的运行配置地址与所选方向不符。")
        print(resource, "已核对运行副本数", len(pods))
    latest = cl.get(RUNTIME_GROUP)["items"]
    latest_refs = {ref(o) for o in latest if o["kind"] in kinds and tracked(o)}
    if set(live) != latest_refs or runtime_topology(items, live) != runtime_topology(latest, live):
        raise Stop("核查期间工作负载或容器发生变化，请等待发布完成后复核。")
    check_active_fields(cl, expected)
    check_auth(cl, desired)
    if stage == "baseline":
        print("已完成切前文件基线检查。上列待核实的进程时序需结合实际任务和会话确认。")
    else:
        print("已核对运行文件及备份进程启动顺序。实际连接及定时清理落点仍需用两端数据库会话、审计或任务记录确认。")


def reload_one(dest, cl, resource, direction, execute):
    resource = canonical_resource(resource)
    saved = next((o for o in read_json(dest / "objects.json") if ref(o) == resource), None)
    if not saved or saved["kind"] not in ("Deployment", "StatefulSet", "DaemonSet") or not tracked(saved):
        raise Stop("请选择备份清单中直接使用业务配置的控制器或 titan-backup。")
    if not (dest / "release.json").is_file():
        raise Stop("未找到本次发布记录。人工发布可按手册使用产品维护流程。")
    desired = direction_config(dest, direction)
    check_published(cl, desired)
    obj = cl.get(resource)
    if obj["metadata"]["uid"] != saved["metadata"]["uid"]:
        raise Stop("控制器已重建，请核对。")
    spec = obj["spec"]
    strategy = spec.get("strategy", {}) if obj["kind"] == "Deployment" else spec.get("updateStrategy", {})
    if spec.get("paused") or strategy.get("type", "RollingUpdate") != "RollingUpdate":
        raise Stop("该对象暂停发布或使用非滚动更新策略，需按青藤自身重载流程处理。")
    if obj["kind"] == "StatefulSet" and strategy.get("rollingUpdate", {}).get("partition", 0):
        raise Stop("StatefulSet 配置了非零 partition；请核对分区发布策略。")
    if spec.get("replicas") == 0:
        print("原副本数为零，保持该工作负载停用", resource)
        return
    meta = spec["template"].get("metadata", {})
    annotations = meta.get("annotations") or {}
    key = "cutover.qtsa.local/reload-id"
    marker = read_json(dest / "snapshot.json")["changeId"] + "-" + direction
    if resource == BACKUP:
        if not (backup_consumer(saved) and backup_consumer(obj)):
            raise Stop("备份服务的共享配置挂载与基线不同。")
        stamp = backup_inputs(cl, cl.get(RUNTIME_GROUP)["items"], desired)
        marker += "-" + str(stamp)
    if annotations.get(key) == marker:
        print("该版本已提交过重载，继续检查 rollout 状态", resource)
        return
    if "metadata" not in spec["template"]:
        op = {"op": "add", "path": "/spec/template/metadata", "value": {"annotations": {key: marker}}}
    elif meta.get("annotations") is None:
        op = {"op": "add", "path": "/spec/template/metadata/annotations", "value": {key: marker}}
    else:
        op = {"op": "add", "path": "/spec/template/metadata/annotations/" + key.replace("/", "~1"), "value": marker}
    if execute:
        cl.patch(obj, [op], dest)
    print(("已提交" if execute else "预览"), resource, "Pod 模板滚动重载，副本数和节点选择器保持原值。")
    print("请等待该对象 rollout 完成并验证数据库端会话，再处理下一组。")


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="action")
    for action, help_text in [
            ("backup", "只读盘点并生成新的本地备份目录"),
            ("status", "只读查看相关工作负载状态"),
            ("prepare", "仅在备份目录 next/ 中替换 VIP 和端口"),
            ("prepare-auth", "离线准备应用账号及产品数据库密文键"),
            ("plan", "仅离线检查 next/ 的 VIP 和端口"),
            ("patrol-template", "本地核对或生成升级包的信创巡检模板"),
            ("verify-config", "只读核对所选方向的活动配置，应用停用时也能执行"),
            ("verify-runtime", "只读核对各副本的运行配置和备份进程启动顺序"),
            ("stop", "预览或停止一个业务工作负载，或暂停一个 CronJob"),
            ("resume", "预览或恢复一个工作负载在备份时的设置"),
            ("reload", "保持副本数，滚动重载一个工作负载"),
            ("apply-config", "预览或发布连接配置及本次管理的凭据"),
            ("restore-config", "预览或还原本次发布的连接配置及凭据")]:
        sub = subs.add_parser(action, help=help_text)
        sub.add_argument("backup_dir", type=Path)
        if action == "backup":
            sub.add_argument("--with-db-auth", action="store_true", help="在私有目录另存登录名配置源及共享 Secret 的数据库密文键")
            sub.add_argument("--ce-endpoint", help="从环境盘点独立确认的 CE 业务地址，默认 QT_CE_ENDPOINT")
        if action == "prepare-auth":
            sub.add_argument("--login", required=True, help="目标完整应用登录名")
            sub.add_argument("--ciphertext-file", required=True, type=Path, help="权限 0600 的产品密文键文件，Kubernetes data 格式")
        if action in ("stop", "resume", "reload"):
            sub.add_argument("resource")
        if action in ("reload", "verify-config", "verify-runtime"):
            sub.add_argument("--direction", required=True, choices=("forward", "rollback"))
        if action == "resume":
            sub.add_argument("--direction", choices=("forward", "rollback"), help="恢复前核对的连接配置方向；启动备份服务时必填")
        if action == "verify-config":
            sub.add_argument("--require-stopped", action="store_true", help="同时核对已识别的应用和任务均已停用")
        if action == "verify-runtime":
            sub.add_argument("--stage", choices=("all", "backup-inputs", "baseline"), default="all")
            sub.add_argument("--vip", help="人工发布时配合 --port 校验 next/ 中的目标")
            sub.add_argument("--port", type=int)
        if action == "patrol-template":
            sub.add_argument("--direction", choices=("forward", "rollback"), default="forward")
            sub.add_argument("--vip")
            sub.add_argument("--port", type=int)
            sub.add_argument("--input", required=True, type=Path, help="本地巡检发布模板或已渲染的 settings.yml")
            sub.add_argument("--output", type=Path, help="生成新候选模板，省略则只核对")
            sub.add_argument("--rendered", action="store_true", help="仅检查已渲染的 settings.yml")
        if action in ("apply-config", "restore-config"):
            sub.add_argument("--mode", default="keep-replicas", choices=("keep-replicas", "stopped"))
            sub.add_argument("--writers-fenced", action="store_true", help="现场已受控停写或已建立单写路由，最终位点已核对")
            sub.add_argument("--env-hook-held", action="store_true", help="现场已通过产品机制控制 titan-env 钩子和排队任务")
            sub.add_argument("--credential-rollout-tested", action="store_true", help="保留副本时已演练凭据、地址混合期间的认证和流量隔离")
        if action in ("prepare", "plan", "apply-config"):
            sub.add_argument("--vip", required=True)
            sub.add_argument("--port", required=True, type=int)
        if action in ("stop", "resume", "reload", "apply-config", "restore-config"):
            sub.add_argument("--execute", action="store_true", help="提交该操作，省略时只预览")
    a = p.parse_args()
    if not a.action:
        p.print_help()
        return
    dest = a.backup_dir.absolute()
    if a.action == "backup":
        backup(dest, a.with_db_auth, a.ce_endpoint)
        return
    if not (dest / "snapshot.json").is_file():
        raise Stop("缺少完整备份 snapshot.json。")
    with contextlib.ExitStack() as stack:
        if getattr(a, "execute", False) or a.action in ("prepare", "prepare-auth"):
            lock = stack.enter_context((dest / ".cutover.lock").open("a"))
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Stop("其他操作正在使用本备份目录。")
        if a.action == "prepare":
            prepare(dest, a.vip, a.port)
            return
        if a.action == "prepare-auth":
            prepare_auth(dest, a.login, a.ciphertext_file)
            return
        if a.action == "patrol-template":
            patrol_template(dest, a.input, a.output, a.vip, a.port, a.rendered, a.direction)
            return
        candidate = validate_next(dest, a.vip, a.port) if a.action in ("plan", "apply-config") else None
        if a.action == "plan":
            if staged_auth(dest):
                print("已核对本地登录名与密文键候选的结构。")
            return
        cl = live_cluster(dest)
        if a.action == "status":
            status_report(cl)
        elif a.action == "verify-config":
            desired = direction_config(dest, a.direction)
            check_published(cl, desired)
            if a.require_stopped:
                stopped_writers(cl)
            detail = "三个地址配置、应用登录名和数据库密文键" if DB_SECRET in desired else "三个地址配置"
            print("已核对" + detail + "，方向 " + a.direction + "。")
        elif a.action == "verify-runtime":
            if a.vip is not None or a.port is not None:
                if a.direction != "forward" or not a.vip or a.port is None:
                    raise Stop("人工发布的目标核对需同时提供 --direction forward、--vip 和 --port。")
                release = dest / "release.json"
                candidate = validate_next(dest, a.vip, a.port, read_json(release) if release.is_file() else None)
                if not release.is_file():
                    candidate.update(staged_auth(dest))
            verify_runtime(dest, cl, a.direction, a.stage, candidate)
        elif a.action in ("stop", "resume"):
            operation(dest, cl, a.action, a.resource, a.execute, getattr(a, "direction", None))
        elif a.action == "reload":
            reload_one(dest, cl, a.resource, a.direction, a.execute)
        else:
            publish(dest, cl, a.action, candidate, a.execute, a.mode, a.writers_fenced,
                    a.env_hook_held, a.credential_rollout_tested)


if __name__ == "__main__":
    try:
        main()
    except (Stop, OSError, ValueError, KeyError) as exc:
        print("操作终止：{}".format(exc), file=sys.stderr)
        sys.exit(1)
