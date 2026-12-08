#!/usr/bin/env python3
"""把青藤的数据源在 CE 和企业版之间整体切换。to-ee 切到企业版，to-ce 切回，plan 只看停启顺序。

默认预览并做只读检查，加 --execute 才执行。执行过程是停服切换：
停全部相关组件 → 确认两端没有业务会话 → 对齐自增 → 发布或还原配置 → 核对发布钩子 → 按依赖顺序恢复 → 核对运行配置。
企业版期间的写入不回流 CE。每一步都可重入：中途失败后原样重跑会从未完成处继续，本工具不会自动回退。

前提：qtcut.py 的 backup --with-db-auth、prepare、prepare-auth 已经准备好快照目录；
连接参数使用 obrefresh.py 的 CE_* / EE_* 环境变量。
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
import obfull  # noqa: E402
import obrefresh  # noqa: E402
import qtcut  # noqa: E402
import qtcred  # noqa: E402

# 已核对版本的停启顺序。快照里出现的其他组件会排在中间并单独提示。
STOP_ORDER = ["daemonset/titan-web", "deployment/titan-gateway", "deployment/titan-connect-agent",
              "statefulset/titan-connect-sh", "deployment/titan-connect-dh", "deployment/titan-connect-selector",
              "deployment/titan-clusterlink-srv", "deployment/titan-event-srv", "deployment/titan-detect-srv",
              "deployment/titan-scan-srv", "deployment/titan-upload-srv", "deployment/titan-anti-virus-srv",
              "deployment/titan-user-srv", "statefulset/titan-job-srv", "deployment/titan-patrol",
              qtcut.WISTERIA, qtcut.BACKUP]
RESUME_ORDER = [qtcut.WISTERIA, "deployment/titan-user-srv", "statefulset/titan-job-srv",
                "deployment/titan-event-srv", "deployment/titan-detect-srv", "deployment/titan-scan-srv",
                "deployment/titan-upload-srv", "deployment/titan-anti-virus-srv", "deployment/titan-clusterlink-srv",
                "deployment/titan-connect-dh", "deployment/titan-connect-selector", "statefulset/titan-connect-sh",
                "deployment/titan-connect-agent", "deployment/titan-gateway", "deployment/titan-patrol",
                "daemonset/titan-web", qtcut.BACKUP]
DEPLOY = ("exec", "titan-deploy-0", "-c", "titan-deploy", "--")
PROBE = re.compile(r"([a-z0-9][a-z0-9.-]*)/([a-z0-9][a-z0-9.-]*)(?:=(mysql|mariadb|obclient))?")
# 只匹配表选项 AUTO_INCREMENT = N。列定义里的关键字和 AUTO_INCREMENT_MODE 不匹配；下一值为 1 时该选项被省略。
NEXT = re.compile(r"\bAUTO_INCREMENT\s*=\s*([0-9]+)", re.I)
AUTO = ("SELECT DISTINCT c.TABLE_NAME FROM information_schema.COLUMNS c JOIN information_schema.TABLES t "
        "ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME AND t.TABLE_TYPE = 'BASE TABLE' "
        "WHERE c.TABLE_SCHEMA = DATABASE() AND c.EXTRA LIKE '%auto_increment%'")


def arrange(apps, template, anchors):
    known = [r for r in template if r in apps]
    unknown = sorted(apps - set(template))
    at = next((known.index(a) for a in anchors if a in known), len(known))
    return known[:at] + unknown + known[at:], unknown


def orders(dest):
    """停启顺序取自快照里实际引用数据库配置的组件，定时任务最先暂停、最后恢复。"""
    objects = [o for o in qtcut.read_json(dest / "objects.json") if qtcut.tracked(o)]
    apps = {qtcut.ref(o) for o in objects if o["kind"] in ("Deployment", "StatefulSet", "DaemonSet")}
    crons = sorted(qtcut.ref(o) for o in objects if o["kind"] == "CronJob")
    stop, unknown = arrange(apps, STOP_ORDER, ("deployment/titan-patrol", qtcut.WISTERIA, qtcut.BACKUP))
    resume, _ = arrange(apps, RESUME_ORDER, ("deployment/titan-gateway", "deployment/titan-patrol",
                                             "daemonset/titan-web", qtcut.BACKUP))
    return crons + stop, resume + crons, unknown


def state(dest, cl, record=None):
    before = qtcut.direction_config(dest, "rollback")
    released = qtcut.direction_config(dest, "forward") if (dest / "release.json").is_file() else None
    auth = qtcut.read_json(dest / "auth-before.json") if qtcut.DB_SECRET in before else {}
    if released is not None and (not isinstance(released, dict) or set(released) != set(before)):
        raise qtcut.Stop("本次发布记录不完整。")
    current = {}
    keys = dict(qtcut.FILES)
    if auth:
        keys.update(qtcut.AUTH_KEYS)
    for cm, key in keys.items():
        live = cl.db_cipher() if cm == qtcut.DB_SECRET else cl.get("configmap/" + cm)
        uid = auth[cm]["uid"] if cm in auth else qtcut.read_json(dest / "configmaps" / (cm + ".json"))["metadata"]["uid"]
        if live["metadata"]["uid"] != uid:
            raise qtcut.Stop("活动配置对象已重建：" + cm)
        current[cm] = live["data"][key]
        if current[cm] != before[cm] and (not released or current[cm] != released[cm]):
            raise qtcut.Stop("活动配置与本次快照或发布记录不符：" + cm)
    if record and record.get("phase") in ("publishing-ee", "publishing-ce"):
        if released is None:
            raise qtcut.Stop("本轮断点缺少原发布记录 release.json。")
        desired = released if record["phase"] == "publishing-ee" else before
        pending = [cm for cm in current if current[cm] != desired[cm]]
        planned = record["pendingObjects"]
        if len(pending) > len(planned) or pending != planned[len(planned) - len(pending):]:
            raise qtcut.Stop("活动配置与本轮记录的发布顺序不符。")
    if current == before:
        return "rollback"
    return "forward" if current == released else "mixed"


# 只比较本次待发布的密文与管理机提供的口令。部署容器只返回匹配结果。
CHECK_CIPHER = """
import base64, contextlib, hmac, json, os, sys
try:
    plain, cipher, config = json.load(sys.stdin)
    decode = lambda value: base64.b64decode(value, validate=True).decode('utf-8')
    sys.path.insert(0, '/data/filter_plugins')
    with open(os.devnull, 'w') as quiet, contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
        from titan_utils import decrypt_string
        actual = decrypt_string(decode(cipher), decode(config))
        actual = actual.encode('utf-8') if isinstance(actual, str) else actual
        ok = hmac.compare_digest(actual, plain.encode('utf-8'))
except Exception:
    ok = False
print('ok' if ok else 'mismatch')
"""


def probe_app(a, cl, ee, auth):
    if not a.probe_container or not a.app_cnf:
        raise ValueError("请设置应用口令 --app-cnf 和每种业务网络出口的 --probe-container Pod名/容器名。")
    login = qtcut.login_env(auth[qtcut.ENV_CM])
    account, _, route = login.partition("@")
    if route.split("#")[0] != ee["tenant"] or ("#" in route and route.split("#", 1)[1] != ee["cluster"]):
        raise ValueError("候选应用登录名的租户或集群与企业版环境不一致。")
    password = qtcred.app_password(a.app_cnf)
    config = cl.k("get", "secret/" + qtcut.DB_SECRET, "-o", "jsonpath={.data.pbeconfig}")
    payload = json.dumps([password, auth[qtcut.DB_SECRET], config]).encode("utf-8")
    result = cl.k("exec", "-i", "titan-deploy-0", "-c", "titan-deploy", "--", "python3", "-B", "-c",
                  CHECK_CIPHER, input_bytes=payload)
    if result.strip() != "ok":
        raise ValueError("应用口令与待发布的产品密文不一致。")
    options = ("[client]\npassword={}\n".format(qtcred.quoted(password))).encode("utf-8")
    query = obrefresh.IDENTITY + ", SUBSTRING_INDEX(CURRENT_USER(),'@',1)"
    for item in a.probe_container:
        match = PROBE.fullmatch(item)
        if not match:
            raise ValueError("--probe-container 须为 Pod名/容器名，容器里的客户端与默认不同时写成 Pod名/容器名=客户端。")
        pod, container, client = match.group(1), match.group(2), match.group(3) or a.probe_client
        try:
            output = cl.k("exec", "-i", pod, "-c", container, "--", "env", "MYSQL_TEST_LOGIN_FILE=/dev/null",
                          client, "--defaults-file=/dev/stdin", "--protocol=TCP", "--connect-timeout=8",
                          "-h", a.vip.strip("[]"), "-P", str(a.port), "-u", login, "--batch", "--skip-column-names",
                          "-e", query, input_bytes=options)
            rows = [line.split("\t") for line in output.splitlines()]
            if len(rows) != 1 or len(rows[0]) != 4 or rows[0][3] != account:
                raise ValueError("实际登录账号与候选账号不符。")
            obrefresh.check_identity(ee, [rows[0][:3]])
        except (qtcut.Stop, ValueError) as exc:
            raise ValueError("{} 经 {}:{} 的应用登录未通过：{}".format(item, a.vip, a.port, exc))
        print("{} 经 {}:{} 已验证候选账号、企业版版本和租户。".format(item, a.vip, a.port))


def ee_candidate(dest, a):
    data = qtcut.validate_next(dest, a.vip, a.port)
    auth = qtcut.staged_auth(dest)
    if not auth:
        raise ValueError("应用探测需要在 CE 上以 --with-db-auth 取快照并准备候选凭据。")
    if (dest / "release.json").exists() and dict(data, **auth) != qtcut.direction_config(dest, "forward"):
        raise ValueError("候选配置与原发布记录不同，请使用本轮锁定的候选。")
    return data, auth


def wait_for(check, seconds, what):
    deadline = time.time() + seconds
    while True:
        try:
            return check()
        except (qtcut.Stop, ValueError) as exc:
            if time.time() >= deadline:
                raise ValueError("{}，等了 {} 秒仍未满足：{}".format(what, seconds, exc))
        time.sleep(5)


def settled(cl, resource, saved):
    """恢复后的就绪判断以快照里的原副本数为准，不依赖 kubectl rollout 对发布策略的要求。"""
    live = cl.get(resource)
    status = live.get("status", {})
    if saved["kind"] == "DaemonSet":
        want = saved.get("status", {}).get("desiredNumberScheduled", 0)
        ready = status.get("numberReady", 0) if status.get("desiredNumberScheduled", 0) == want else -1
    else:
        want, ready = saved["spec"].get("replicas", 1), status.get("readyReplicas", 0)
    if ready != want or status.get("observedGeneration", 0) < live["metadata"].get("generation", 0):
        raise ValueError("{} 就绪 {}/{}".format(resource, max(ready, 0), want))


def stamp(text):
    value = text.strip().rsplit("-", 1)[-1]
    if not value.isdigit():
        raise ValueError("无法识别版本戳：" + text.strip()[:80])
    return int(value)


def hook_idle(cl):
    """发布源的版本戳不比现场新时，改动 titan-env 不会触发产品的自动升级。"""
    def image(resource):
        return cl.get(resource)["spec"]["template"]["spec"]["containers"][0]["image"]
    try:
        source = stamp(cl.k(*DEPLOY, "grep", "^common_tag:", "/data/var_file.yml"))
        live = [stamp(cl.get("configmap/titan-app-version")["data"]["titan-app-version"]),
                stamp(image("daemonset/titan-web")), stamp(image(qtcut.WISTERIA))]
    except (qtcut.Stop, KeyError, IndexError, ValueError) as exc:
        raise ValueError("无法核对发布钩子的版本戳（{}）。人工确认后可加 --skip-hook-check。".format(exc))
    if any(source > value for value in live):
        raise ValueError("发布源的版本戳比现场新，改动 titan-env 会触发自动升级。先处理升级再切换。")


def upgrade_mark(cl):
    try:
        return cl.k(*DEPLOY, "stat", "-c", "%Y", "/logs/upgrade.log").strip()
    except qtcut.Stop:
        return ""


def autoinc_tables(target, db):
    names = {r[0] for r in obrefresh.sql(target, AUTO, db)}
    if any(not obrefresh.NAME.fullmatch(n) for n in names):
        raise ValueError("{} 的 {} 有含特殊字符的表名，需人工处理。".format(target["label"], db))
    return names


def autoinc_scope(ce, ee, db, forward, at_cutover=None):
    """两端都有、需要对齐的自增表。
    切往企业版：企业版必须有 CE 的全部自增表，缺表说明副本不完整。
    切回 CE：只要求 CE 没有少掉切出时的表。产品每晚在企业版上轮转监控表、清理旧表，
    企业版期间新出现或被清理的表与 CE 无关，不能挡住切回。"""
    on_ce, on_ee = autoinc_tables(ce, db), autoinc_tables(ee, db)
    missing, where = (on_ce - on_ee, ee) if forward else (set(at_cutover or ()) - on_ce, ce)
    if missing:
        tables = "、".join("{}.{}".format(db, name) for name in sorted(missing))
        raise ValueError("{} 缺少 {} 对应的自增表或自增列，请核对表结构后重试。".format(where["label"], tables))
    return sorted(on_ce & on_ee)


def next_values(target, db, names):
    if not names:
        return {}
    script = "".join("SHOW CREATE TABLE `{}`;\n".format(n) for n in names).encode("utf-8")
    values = {}
    for row in obrefresh.sql(target, None, db, script, raw=False):
        found = NEXT.findall(row[1]) if len(row) == 2 else None
        if found is None or len(found) > 1:
            raise ValueError("无法读取 {} 上 {} 的自增下一值。".format(target["label"], db))
        values[row[0]] = int(found[0]) if found else 1
    if set(values) != set(names):
        raise ValueError("{} 上 {} 的自增表清单读取不完整。".format(target["label"], db))
    return values


def behind(ce, ee, dbs, forward, at_cutover=None):
    source, target = (ce, ee) if forward else (ee, ce)
    lines = []
    for db in dbs:
        names = autoinc_scope(ce, ee, db, forward, (at_cutover or {}).get(db))
        want = next_values(source, db, names)
        have = next_values(target, db, names)
        lines += ["ALTER TABLE `{}`.`{}` AUTO_INCREMENT = {};\n".format(db, t, want[t])
                  for t in names if have[t] < want[t]]
    return lines


def align(target, pending, dest, tag):
    """只上调，提交全部调整后重新读取目标端验证。"""
    lines = pending()
    if lines:
        (dest / "autoinc-{}-{}.sql".format(tag, time.strftime("%Y%m%d-%H%M%S"))).write_text("".join(lines), encoding="utf-8")
        obrefresh.sql(target, None, script="".join(lines).encode("utf-8"))
        if pending():
            raise ValueError("{} 的自增值上调后复查仍偏小，已停止。".format(target["label"]))
    return len(lines)


def switch(a, forward):
    dest = a.backup_dir.resolve()
    binding = dest / "switch-work-root.json"
    bound_root = qtcut.read_json(binding) if binding.exists() else None
    root = a.work_root or os.environ.get("QT_WORK_ROOT") or bound_root
    if not root:
        raise ValueError("请用 --work-root 或 QT_WORK_ROOT 指定本环境定时刷新的工作目录。")
    a.work_root = Path(root).resolve()
    os.umask(0o077)
    with obrefresh.work_lock(a.work_root), (dest / ".cutover.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("其他操作正在使用本快照目录。")
        if binding.exists() and qtcut.read_json(binding) != str(a.work_root):
            raise ValueError("工作目录与本快照首次切换时使用的目录不同。")
        switch_locked(a, forward, dest)


def switch_locked(a, forward, dest):
    direction, action = ("forward", "切到企业版") if forward else ("rollback", "切回 CE")
    dbs = obfull.schema_list(a.schemas)
    if len(dbs) != a.expected_count:
        raise ValueError("清单库数与 --expected-count 不一致。")
    snap = qtcut.read_json(dest / "snapshot.json")
    if not snap.get("dbAuth"):
        raise ValueError("切换须使用切出 CE 前以 --with-db-auth 保存的原快照。")
    qtcut.require_ce(qtcut.direction_config(dest, "rollback"), a.ce_endpoint)
    active = a.work_root / obrefresh.ACTIVE
    record = qtcut.read_json(active) if active.exists() else {}
    owner = {"snapshot": str(dest), "changeId": snap["changeId"], "namespaceUID": snap["namespaceUID"],
             "schemas": sorted(dbs)}
    if record and any(record.get(key) != value for key, value in owner.items()):
        raise ValueError("本轮已绑定首次切出前的 CE 快照及业务库，请使用 {}".format(record.get("snapshot")))
    cl = qtcut.live_cluster(dest)
    now = state(dest, cl, record)
    phase = record.get("phase")
    if record and phase not in ("stopping-ee", "publishing-ee", "resuming-ee", "ee",
                                "stopping-ce", "publishing-ce", "resuming-ce"):
        raise ValueError("切换阶段记录不完整，请核对原快照和切换日志。")
    if now == "mixed" and phase not in ("publishing-ee", "publishing-ce"):
        raise ValueError("活动配置混合，缺少本轮正在发布的断点记录。")
    if ((phase in ("ee", "resuming-ee") and now != "forward") or
            (phase == "resuming-ce" and now != "rollback") or
            (phase == "stopping-ee" and now != "rollback") or
            (phase == "stopping-ce" and now != "forward")):
        raise ValueError("活动配置与本轮切换阶段不符，请核对发布记录。")
    if forward and (phase in ("stopping-ce", "publishing-ce", "resuming-ce") or
                    (not record and now != "rollback")):
        raise ValueError("缺少本轮正向断点或已开始回切。请使用原 CE 快照完成回切。")
    print("{}，当前配置方向 {}。".format(action, now))
    if (forward and phase == "ee") or (not forward and not record and now == "rollback"):
        qtcut.verify_runtime(dest, cl, direction, "all")
        print("已在目标方向，运行配置核对通过。")
        return

    stop_order, resume_order, unknown = orders(dest)
    print("停止顺序：" + " → ".join(stop_order))
    print("恢复顺序：" + " → ".join(resume_order))
    if unknown and not a.accept_unknown:
        raise ValueError("快照里有本工具没有核对过的组件：{}。确认停启位置后加 --accept-unknown。".format("、".join(unknown)))

    strict = forward and (a.final_refresh or record.get("strict", False))
    refresh_now = strict and now == "rollback" and phase in (None, "stopping-ee")
    ce = obrefresh.side("CE", refresh_now)
    # 配置仍指向 CE 时的 to-ce 只是把停到一半的组件恢复起来，不需要企业版
    ee = obrefresh.side("EE", refresh_now) if forward or now != "rollback" else None
    routes = {s["label"]: obrefresh.database_route(s) for s in (ce, ee) if s}
    if record and any(record["routes"][label] != route for label, route in routes.items() if label in record["routes"]):
        raise ValueError("数据库连接目标与本轮切出时的记录不一致。")
    old, new = (ce, ee) if forward else (ee, ce)
    candidate, auth = ee_candidate(dest, a) if forward else (None, None)
    obrefresh.identity(ce)
    if ee:
        try:
            obrefresh.identity(ee)
        except ValueError as exc:
            raise ValueError("无法确认企业版：{}。企业版不可达按故障处理，恢复连接后再执行。".format(exc))
    if not a.skip_hook_check:
        hook_idle(cl)

    def ready_copy():
        status = obrefresh.report(a)
        if status.get("scope") != obrefresh.replica_scope(ce, ee, dbs, a.ce_endpoint):
            raise ValueError("刷新记录未对应当前 CE、企业版与业务库清单，请用本版本重新刷新。")
        if record.get("phase") in ("publishing-ee", "resuming-ee") and status["run"] != record.get("refreshRun"):
            raise ValueError("刷新批次与本轮发布断点不符。")
        if strict and status.get("verification") != "strict":
            raise ValueError("本轮需要停服后的精确对账记录。")
        return status["run"]

    if forward:
        if not refresh_now:
            ready_copy()
        elif a.critical_tables:
            obrefresh.critical_tables(a.critical_tables, {db: obrefresh.tables(ce, db) for db in dbs})
        probe_app(a, cl, ee, auth)
    if now != direction and not refresh_now:
        for db in dbs:
            autoinc_scope(ce, ee, db, forward, record.get("autoincTables", {}).get(db))
    if not a.execute:
        print("预览结束，只读检查通过。加 --execute 才会停服并切换。")
        return

    def step(message):
        print(time.strftime("%H:%M:%S ") + message, flush=True)
        with (dest / "switch.log").open("a", encoding="utf-8") as log:
            log.write("{} {} {}\n".format(time.strftime("%Y-%m-%d %H:%M:%S"), action, message))

    def save(stage):
        record["phase"] = stage
        qtcut.write_json(active, record)

    if not record:
        record = dict(owner, cycle=uuid.uuid4().hex, strict=bool(strict), routes=routes)
        qtcut.write_json(dest / "switch-work-root.json", str(a.work_root))
        save("stopping-ee" if forward else "stopping-ce")
    if strict and not record.get("strict"):
        record["strict"] = True
        save(record["phase"])
    if not forward and now == "forward" and phase not in ("publishing-ce", "resuming-ce"):
        save("stopping-ce")

    publishing = "publishing-ee" if forward else "publishing-ce"
    if now != direction:
        step("停止组件")
        for resource in stop_order:
            qtcut.operation(dest, cl, "stop", resource, True)
        wait_for(lambda: qtcut.stopped_writers(cl), a.stop_timeout, "等待组件退出")
        wait_for(lambda: obrefresh.guard_sessions(old, dbs), a.session_timeout, "等待旧连接断开")
        obrefresh.guard_sessions(new, dbs)
        if refresh_now:
            step("停服后最终刷新企业版并精确对账")
            obrefresh.refresh_locked(argparse.Namespace(
                schemas=a.schemas, expected_count=a.expected_count, work_root=a.work_root, context=cl.context,
                ce_endpoint=a.ce_endpoint, threads=a.threads, keep=2, row_slack=0, row_tolerance=0, execute=True),
                strict=True, critical_file=a.critical_tables)
        def pending():
            return behind(ce, ee, dbs, forward, record.get("autoincTables"))
        step("对齐自增，上调 {} 张表".format(align(new, pending, dest, direction)))
        if forward:
            record["refreshRun"] = ready_copy()
            # 切回时用它确认 CE 在企业版期间没有少表
            record["autoincTables"] = {db: sorted(autoinc_tables(ce, db)) for db in dbs}
        if record["phase"] != publishing:
            record["hookMark"] = None if a.skip_hook_check else upgrade_mark(cl)
        def journal(pending_objects):
            record["pendingObjects"] = list(pending_objects)
            record["routes"].update(routes)
            save(publishing)

        step("发布配置")
        try:
            qtcut.publish(dest, cl, "apply-config" if forward else "restore-config", candidate,
                          True, "stopped", True, True, before_patches=journal)
        except qtcut.Stop as exc:
            if state(dest, cl, record) == direction:
                raise ValueError("配置已发布，但发布后有组件被拉起，请先核对：{}".format(exc))
            raise
        if record["phase"] != publishing:
            raise ValueError("活动配置在发布步骤之外发生了变化，请核对。")
    else:
        step("配置已在目标方向，跳过停服和发布，继续恢复组件")

    qtcut.check_published(cl, qtcut.direction_config(dest, direction))
    if record["phase"] == publishing and not a.skip_hook_check:
        step("等待 {} 秒核对发布钩子".format(a.hook_wait))
        time.sleep(a.hook_wait)
        qtcut.stopped_writers(cl)
        if upgrade_mark(cl) != record.get("hookMark"):
            raise ValueError("发布钩子启动了升级，先人工核对升级日志，再决定是否继续。")
    if forward:
        ready_copy()
    save("resuming-ee" if forward else "resuming-ce")
    saved = {qtcut.ref(o): o for o in qtcut.read_json(dest / "objects.json")}
    for resource in resume_order:
        step("恢复 " + resource)
        if resource == qtcut.BACKUP:
            wait_for(lambda: qtcut.operation(dest, cl, "resume", resource, True, direction),
                     a.ready_timeout, "等待 Wisteria 生成共享配置")
        else:
            qtcut.operation(dest, cl, "resume", resource, True, direction)
        if not resource.startswith("cronjob/"):
            wait_for(lambda: settled(cl, resource, saved[resource]), a.ready_timeout, "等待就绪")
    wait_for(lambda: qtcut.verify_runtime(dest, cl, direction, "all"), a.verify_timeout, "运行配置核对")
    if forward:
        save("ee")
    else:
        # 即使是旧版切出的快照，也不能再次使用企业版承接写入前留下的 ok。
        status_path = a.work_root / obrefresh.STATUS
        if status_path.exists() and (dest / "release.json").exists():
            status = qtcut.read_json(status_path)
            status.update(result="consumed", error="企业版已承接过业务，切回后需重新刷新。")
            qtcut.write_json(status_path, status)
        active.unlink()
        qtcut.sync_directory(active.parent)
    step("完成")


def probe_arguments(sub):
    sub.add_argument("--vip", required=True, help="青藤连接企业版用的中转地址或企业版入口")
    sub.add_argument("--port", required=True, type=int)
    sub.add_argument("--app-cnf", type=Path, default=os.environ.get("QT_APP_CNF") or None,
                     help="待发布应用账号的 0600 客户端口令配置，默认 QT_APP_CNF")
    sub.add_argument("--probe-container", action="append",
                     help="业务网络出口的 Pod名/容器名，可加 =客户端；可多次指定，默认 QT_PROBE_CONTAINERS")
    sub.add_argument("--probe-client", choices=("mysql", "obclient", "mariadb"),
                     default=os.environ.get("QT_PROBE_CLIENT") or "mysql", help="探测容器内默认使用的 SQL 客户端")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subs = p.add_subparsers(dest="action")
    plan = subs.add_parser("plan", help="只读本地快照，列出停启顺序")
    plan.add_argument("backup_dir", type=Path)
    probe = subs.add_parser("probe", help="只读验证管理机和业务 Pod 的企业版登录路径，首次刷新前可用")
    probe.add_argument("backup_dir", type=Path)
    probe_arguments(probe)
    for action, text in (("to-ee", "切到企业版"), ("to-ce", "切回 CE")):
        sub = subs.add_parser(action, help=text)
        sub.add_argument("backup_dir", type=Path, help="qtcut.py backup 生成并已准备好候选配置的快照目录")
        sub.add_argument("--schemas", type=Path, required=True, help="业务库清单")
        sub.add_argument("--expected-count", type=int, default=os.environ.get("QT_EXPECTED_COUNT", "7"))
        sub.add_argument("--work-root", type=Path, help="本环境定时刷新的目录，默认 QT_WORK_ROOT 或原快照绑定目录")
        sub.add_argument("--ce-endpoint", default=os.environ.get("QT_CE_ENDPOINT") or qtcut.SOURCE,
                         help="从环境盘点独立确认的 CE 业务地址，默认 QT_CE_ENDPOINT")
        sub.add_argument("--accept-unknown", action="store_true", help="已核对快照里未列入内置顺序的组件")
        sub.add_argument("--skip-hook-check", action="store_true", help="已人工确认发布钩子受控，跳过版本戳和升级日志核对")
        sub.add_argument("--stop-timeout", type=int, default=600, help="等待组件退出的秒数，默认 600")
        sub.add_argument("--session-timeout", type=int, default=120, help="等待旧连接断开的秒数，默认 120")
        sub.add_argument("--hook-wait", type=int, default=45, help="发布后观察钩子的秒数，默认 45")
        sub.add_argument("--ready-timeout", type=int, default=300, help="每个组件恢复就绪的等待秒数，默认 300")
        sub.add_argument("--verify-timeout", type=int, default=120, help="运行配置核对的重试秒数，默认 120")
        sub.add_argument("--execute", action="store_true")
        if action == "to-ee":
            probe_arguments(sub)
            sub.add_argument("--max-age-hours", type=float, default=36, help="允许副本落后的小时数，默认 36")
            sub.add_argument("--final-refresh", action="store_true", help="停服后全量刷新，逐表精确计数并核对关键表内容")
            sub.add_argument("--critical-tables", type=Path, default=os.environ.get("QT_CRITICAL_TABLES") or None,
                             help="最终刷新时逐行核对内容的 库.表 清单，默认全部表")
            sub.add_argument("--threads", type=int, default=2, help="最终刷新的导数并发")
    a = p.parse_args()
    if not a.action:
        p.print_help()
        return
    if not (a.backup_dir.absolute() / "snapshot.json").is_file():
        raise ValueError("缺少完整快照 snapshot.json。")
    if a.action == "plan":
        stop_order, resume_order, unknown = orders(a.backup_dir.absolute())
        print("停止顺序：\n  " + "\n  ".join(stop_order))
        print("恢复顺序：\n  " + "\n  ".join(resume_order))
        print("未列入内置顺序、排在中间的组件：" + ("、".join(unknown) or "无"))
        return
    if a.action in ("probe", "to-ee") and not a.probe_container:
        a.probe_container = os.environ.get("QT_PROBE_CONTAINERS", "").split()
    if a.action == "probe":
        dest = a.backup_dir.resolve()
        _, auth = ee_candidate(dest, a)
        cl = qtcut.live_cluster(dest)
        ee = obrefresh.side("EE", False)
        obrefresh.identity(ee)
        probe_app(a, cl, ee, auth)
        return
    if a.action == "to-ce":
        a.final_refresh = False
    switch(a, a.action == "to-ee")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, qtcut.Stop) as exc:
        sys.exit("操作终止：" + str(exc))
