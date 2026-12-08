package cutover

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

func controllerUID(o Obj) string {
	for _, r := range list(o, "metadata", "ownerReferences") {
		if flag(r, "controller") {
			return str(r, "uid")
		}
	}
	return ""
}

// readyPods 返回一个控制器名下的全部 Pod，要求控制器已收敛、副本齐全并且全部就绪。
func readyPods(items []Obj, controller Obj) ([]Obj, error) {
	k, id := kind(controller), uid(controller)
	owners := map[string]bool{id: true}
	if k == "Deployment" {
		owners = map[string]bool{}
		for _, o := range items {
			if kind(o) == "ReplicaSet" && controllerUID(o) == id {
				owners[uid(o)] = true
			}
		}
	}
	var pods []Obj
	for _, o := range items {
		phase := str(o, "status", "phase")
		if kind(o) == "Pod" && owners[controllerUID(o)] && phase != "Failed" && phase != "Succeeded" {
			pods = append(pods, o)
		}
	}
	status := dict(controller, "status")
	desired, updated := num(controller, 1, "spec", "replicas"), num(status, 0, "updatedReplicas")
	if k == "DaemonSet" {
		desired, updated = num(status, -1, "desiredNumberScheduled"), num(status, 0, "updatedNumberScheduled")
	}
	settled := num(status, 0, "observedGeneration") >= num(controller, 1, "metadata", "generation")
	if !settled || desired < 0 || updated != desired || len(pods) != desired {
		return nil, errors.New(ref(controller) + " 正在收敛或副本不齐，请等待后复核")
	}
	for _, pod := range pods {
		ready := false
		for _, c := range list(pod, "status", "conditions") {
			if str(c, "type") == "Ready" && str(c, "status") == "True" {
				ready = true
			}
		}
		if has(pod, "metadata", "deletionTimestamp") || !ready {
			return nil, errors.New(ref(pod) + " 正在终止或尚未就绪")
		}
	}
	sort.Slice(pods, func(i, j int) bool { return name(pods[i]) < name(pods[j]) })
	return pods, nil
}

// runtimeTopology 记下所核对的控制器、Pod 和容器的身份，用来发现核对期间的更替。
func runtimeTopology(items []Obj, resources map[string]bool) (string, error) {
	result := map[string]any{}
	for _, o := range items {
		if !resources[ref(o)] {
			continue
		}
		pods, err := readyPods(items, o)
		if err != nil {
			return "", err
		}
		var identities []any
		for _, pod := range pods {
			var containers []string
			for _, s := range list(pod, "status", "containerStatuses") {
				containers = append(containers, fmt.Sprintf("%s|%s|%d", str(s, "name"), str(s, "containerID"), num(s, 0, "restartCount")))
			}
			sort.Strings(containers)
			identities = append(identities, []any{uid(pod), containers})
		}
		result[ref(o)] = []any{uid(o), num(o, 0, "metadata", "generation"), identities}
	}
	data, err := json.Marshal(result)
	return string(data), err
}

// 兼容现场容器里的 Python 2 和 3。探针只返回是否匹配、文件时间和进程的先后关系。
const javaProbe = `import json, os, sys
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
                args = f.read().split(b"\x00")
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
`

// javaFile 在容器里核对一个 java.json 的数据库字段，返回文件的修改时间。
// scheduler 为真时还要求唯一的 schedule.py 进程在文件最后写入之后启动。
func javaFile(ctx context.Context, cl *Cluster, pod Obj, container, path string, expected []string, scheduler bool) (int64, error) {
	want, _ := json.Marshal(expected)
	mode := "file"
	if scheduler {
		mode = "scheduler"
	}
	raw, err := cl.K(ctx, nil, "exec", name(pod), "-c", container, "--", "python", "-B", "-c", javaProbe, path, string(want), mode)
	var result []any
	if err != nil || json.Unmarshal([]byte(raw), &result) != nil || len(result) != 3 {
		return 0, fmt.Errorf("%s 的容器 %s 读不到预期的数据库配置或进程信息：%s", ref(pod), container, path)
	}
	if matches, _ := result[0].(bool); !matches {
		return 0, fmt.Errorf("%s 里 %s 的数据库连接字段与所选方向不一致", ref(pod), path)
	}
	if after, _ := result[2].(bool); scheduler && !after {
		return 0, errors.New(ref(pod) + " 无法确认唯一的 schedule.py 进程是在共享文件最后写入之后启动的")
	}
	stamp, _ := result[1].(float64)
	return int64(stamp), nil
}

const sharedAuthProbe = `import hashlib,json,sys
with open(sys.argv[1]) as f:
    d=json.load(f)
def digest(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()
print("ok" if [digest(d["mysql"]["password"]),digest(d["base"]["pbeconfig"])]==sys.argv[2:] else "mismatch")`

// backupInputs 核对 Wisteria 写出的运行文件和共享文件；inspectBackup 为真时也核对备份服务读到的共享文件。
func backupInputs(ctx context.Context, cl *Cluster, items []Obj, desired map[string]string, inspectBackup, scheduler bool) (int64, error) {
	controllers := map[string]Obj{}
	for _, o := range items {
		if kind(o) == "Deployment" {
			controllers[ref(o)] = o
		}
	}
	if controllers[Wisteria] == nil || controllers[Backup] == nil || !backupConsumer(controllers[Backup]) {
		return 0, errors.New("没有找到现场的 Wisteria 和备份服务共享卷拓扑，请重新盘点")
	}
	expected, _, _, err := dbFields(desired)
	if err != nil {
		return 0, err
	}
	login, err := loginEnv(desired[EnvCM], "")
	if err != nil {
		return 0, err
	}
	expected = append(expected, login)
	writers, err := readyPods(items, controllers[Wisteria])
	if err != nil {
		return 0, err
	}
	if len(writers) == 0 {
		return 0, errors.New("没有运行中的 Wisteria 副本可以核对共享文件")
	}
	pbe, err := cl.pbeConfig(ctx)
	if err != nil {
		return 0, err
	}
	keyHash, err := hashSecret(pbe)
	if err != nil {
		return 0, err
	}
	cipherHash, err := hashSecret(desired[DBSecret])
	if err != nil {
		return 0, err
	}

	stamps := map[int64]bool{}
	for _, pod := range writers {
		if _, err := javaFile(ctx, cl, pod, "titan-wisteria", javaJSON, expected, false); err != nil {
			return 0, err
		}
		if inspectBackup {
			if _, err := javaFile(ctx, cl, pod, "titan-wisteria", upgradeJSON, expected, false); err != nil {
				return 0, err
			}
		}
		stamp, err := javaFile(ctx, cl, pod, "titan-wisteria", sharedJSON, expected, false)
		if err != nil {
			return 0, err
		}
		ok, err := cl.K(ctx, nil, "exec", name(pod), "-c", "titan-wisteria", "--", "python", "-B", "-c", sharedAuthProbe, sharedJSON, cipherHash, keyHash)
		if err != nil || strings.TrimSpace(ok) != "ok" {
			return 0, errors.New("Wisteria 共享文件中的口令或加密配置尚未与已发布凭据对齐")
		}

		stamps[stamp] = true
	}
	checked := map[string]bool{Wisteria: true}
	if inspectBackup {
		checked[Backup] = true
		readers, err := readyPods(items, controllers[Backup])
		if err != nil {
			return 0, err
		}
		if len(readers) == 0 {
			return 0, errors.New("备份服务当前停用，无法核对它挂载的文件和进程")
		}
		for _, pod := range readers {
			if !backupConsumer(pod) {
				return 0, errors.New(ref(pod) + " 的共享卷挂载已变化")
			}
			stamp, err := javaFile(ctx, cl, pod, "titan-backup", sharedJSON, expected, scheduler)
			if err != nil {
				return 0, err
			}
			stamps[stamp] = true
		}
	}
	if len(stamps) != 1 {
		return 0, errors.New("各副本读到的共享文件修改时间不一致，等复制完成后再核对")
	}
	latest, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return 0, err
	}
	before, err := runtimeTopology(items, checked)
	if err != nil {
		return 0, err
	}
	if after, err := runtimeTopology(latest, checked); err != nil || after != before {
		return 0, errors.New("读取共享文件期间相关的 Pod 或容器发生了更替，稳定后再核对")
	}
	for stamp := range stamps {
		return stamp, nil
	}
	return 0, nil
}

// Only database names leave the container. Password and route checks run against
// each effective DSN (including inherited slave credentials) in the product section.
func webDatabases(ctx context.Context, cl *Cluster, pod Obj, want []byte) (string, error) {
	out, err := cl.K(ctx, nil, "exec", name(pod), "-c", "titan-web", "--", "/usr/local/php/bin/php", "-r", webINIProbe, "--", string(want), "/data/app/www/titan-web/conf/product/application.ini", "databases")
	if err == nil && strings.HasPrefix(out, "!") {
		why := webProblems[strings.TrimSpace(out[1:])]
		if why == "" {
			why = "探针报告了未知的问题"
		}
		return "", fmt.Errorf("%s 的 application.ini 没有通过核对：%s", ref(pod), why)
	}
	var groups map[string]string
	if err != nil || json.Unmarshal([]byte(out), &groups) != nil || len(groups) == 0 {
		return "", fmt.Errorf("%s 的 application.ini 探针没有返回可用的结果，请核对容器里的 PHP 和配置文件路径", ref(pod))
	}
	normalized, _ := json.Marshal(groups)
	return string(normalized), nil
}

// Web 探针报出的各项。探针按产品现有的连接名和写法解析，换一个产品版本可能认不出。
var webProblems = map[string]string{
	"layout":     "读不出 product 段或它继承的段",
	"dsn":        "有数据库连接不是带主机和库名的 mysql DSN，工具认不出这种写法",
	"route":      "有数据库连接的地址或端口不是所选方向的值",
	"credential": "有数据库连接的账号或密文不是所选方向的值",
	"groups":     "缺少工具认识的数据库连接名。这个产品版本的 Web 配置与工具认识的不同，需要先适配工具",
}

func webBaseline(ctx context.Context, cl *Cluster, data map[string]string, loginText, cipher string) (string, error) {
	items, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return "", err
	}
	for _, o := range items {
		if ref(o) != "daemonset/titan-web" {
			continue
		}
		pods, err := readyPods(items, o)
		if err != nil {
			return "", err
		}
		if len(pods) == 0 {
			return "", errors.New("没有就绪的 Web 副本可建立连接清单")
		}
		_, web, _, err := dbFields(data)
		if err != nil {
			return "", err
		}
		login, err := loginEnv(loginText, "")
		if err != nil {
			return "", err
		}
		hash, err := hashSecret(cipher)
		if err != nil {
			return "", err
		}
		want, _ := json.Marshal([]string{web[0], web[1], login, hash})
		var base string
		for _, p := range pods {
			v, err := webDatabases(ctx, cl, p, want)
			if err != nil {
				return "", err
			}
			if base != "" && base != v {
				return "", errors.New("CE Web 副本的连接库名不一致")
			}
			base = v
		}
		return base, nil
	}
	return "", nil
}

//go:embed probes/web.php
var webINIProbe string

const phpProbe = `$d=json_decode(file_get_contents("/data/app/www/titan-web/conf/build.json"),true);
$wanted=json_decode($argv[1],true);
$out=array(); foreach (array("web","agent_monitor") as $k) {
  foreach (array("ip","port") as $f) { if (!isset($d["db"][$k][$f])) exit(2); $out[]=(string)$d["db"][$k][$f]; }
} if (count($wanted)==6) { foreach (array("web","agent_monitor") as $k) {
  if (!isset($d["db"][$k]["user"])) exit(2); $out[]=$d["db"][$k]["user"];
} } echo ($out === $wanted) ? "ok" : "mismatch";`

// 巡检镜像里用 awk 从渲染好的 YAML 里识别 application.mysqlConfig.addr。
const patrolProbe = `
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
`

// MSS 镜像只有 BusyBox awk。逐个处理 JSON 的词，只认顶层 mysql 对象的直接字段。
const mssProbe = `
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
`

func trackedControllers(items []Obj) map[string]Obj {
	out := map[string]Obj{}
	for _, o := range items {
		if k := kind(o); (k == "Deployment" || k == "StatefulSet" || k == "DaemonSet") && tracked(o) {
			out[ref(o)] = o
		}
	}
	return out
}

// VerifyRuntime 核对每个运行中的副本实际加载的数据库地址和登录名就是所选方向的值。
// 核对的是容器里渲染出来的运行文件，不是 ConfigMap。
func (s *Switch) verifyRuntime(ctx context.Context, direction string, baseline bool, states workloadStates, logf func(string, ...any)) error {
	cl, dest := s.Cl, s.Dest
	desired, err := directionConfig(dest, direction)
	if err != nil {
		return err
	}
	recheck := func() error {
		if err := checkActiveFields(ctx, cl, desired); err != nil {
			return err
		}
		return checkAuth(ctx, cl, desired)
	}
	if err := recheck(); err != nil {
		return err
	}
	java, web, patrol, err := dbFields(desired)
	if err != nil {
		return err
	}
	login, err := loginEnv(desired[EnvCM], "")
	if err != nil {
		return err
	}
	java = append(java, login)
	web = append(web, login, login)
	webJSON, _ := json.Marshal(web)
	cipherHash, err := hashSecret(desired[DBSecret])
	if err != nil {
		return err
	}
	webINIWant, _ := json.Marshal([]string{web[0], web[1], login, cipherHash})
	meta, err := snapshotMeta(dest)
	if err != nil {
		return err
	}
	base := str(meta, "webDatabases")
	items, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	live := trackedControllers(items)
	objects, err := savedObjects(dest)
	if err != nil {
		return err
	}
	original := trackedControllers(objects)
	checkHeld := func(items []Obj) error {
		seen := map[string]bool{}
		for _, o := range items {
			if r := ref(o); states[r] == workloadHeld && paused(o) && !outstanding(o) {
				seen[r] = true
			}
		}
		for r, state := range states {
			if state == workloadHeld && !seen[r] {
				return fmt.Errorf("%s 应保持本次停服前的人工暂停状态", r)
			}
		}
		return nil
	}
	if err := checkHeld(items); err != nil {
		return err
	}
	var missing []string
	for r := range original {
		if live[r] == nil {
			missing = append(missing, r)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return errors.New("下列原有组件缺失，或者它们引用的配置变了：" + strings.Join(missing, "、"))
	}
	if _, err := backupInputs(ctx, cl, items, desired, true, !baseline); err != nil {
		return err
	}
	if err := s.backupRuntime(ctx, desired, direction == forward, baseline, false); err != nil {
		return err
	}
	resources := make([]string, 0, len(live))
	for r := range live {
		resources = append(resources, r)
	}
	sort.Strings(resources)
	for _, resource := range resources {
		if resource == Backup || resource == Wisteria {
			continue
		}
		obj := live[resource]
		pods, err := readyPods(items, obj)
		if err != nil {
			return err
		}
		if states[resource] == workloadHeld {
			if !paused(obj) || len(pods) != 0 {
				return fmt.Errorf("%s 应当维持人工暂停，现在仍在运行", resource)
			}
			logf("%s 保持人工暂停", resource)
			continue
		}
		if saved := original[resource]; saved != nil && len(pods) == 0 {
			previous := num(saved, 1, "spec", "replicas")
			if kind(saved) == "DaemonSet" {
				previous = num(saved, 0, "status", "desiredNumberScheduled")
			}
			if previous != 0 {
				return errors.New(resource + " 在快照里有副本，现在没有运行的副本可以核对")
			}
		}
		maps, _ := references(obj)
		for _, pod := range pods {
			component := name(obj)
			var result string
			switch {
			case resource == "daemonset/titan-web":
				result, err = cl.K(ctx, nil, "exec", name(pod), "-c", component, "--", "/usr/local/php/bin/php", "-r", phpProbe, "--", string(webJSON))
				if err == nil && strings.TrimSpace(result) == "ok" {
					dbs, err := webDatabases(ctx, cl, pod, webINIWant)
					if err != nil {
						return err
					}
					if base != "" && dbs != base {
						return fmt.Errorf("%s 的 application.ini 连接库名与原 CE 快照不符", ref(pod))
					}
				}
			case resource == "deployment/titan-patrol":
				result, err = cl.K(ctx, nil, "exec", name(pod), "-c", component, "--", "awk", "-v", "wanted="+patrol, "-v", "wanted_login="+login,
					patrolProbe, "/data/app/titan-go-patrol/config/settings.yml")
				if err == nil && strings.TrimSpace(result) == "ok" {
					result, err = cl.K(ctx, nil, "exec", name(pod), "-c", "titan-mss-connector", "--", "awk", "-v", "ip="+java[0], "-v", "port="+java[1],
						"-v", "eps="+java[2], "-v", "wanted_login="+login, mssProbe, javaJSON)
					if err != nil {
						return errors.New(ref(pod) + " 读不到 titan-mss-connector 的 " + javaJSON)
					}
					if strings.TrimSpace(result) != "ok" {
						return errors.New(ref(pod) + " 的 titan-mss-connector 运行连接字段与所选方向不符")
					}
				}
			case maps["titan-java-config"]:
				if _, err := javaFile(ctx, cl, pod, component, javaJSON, java, false); err != nil {
					return err
				}
				continue
			default:
				return errors.New("这个组件的运行文件需要另行核对：" + resource)
			}
			if err != nil {
				return err
			}
			if strings.TrimSpace(result) != "ok" {
				return errors.New(ref(pod) + " 的运行配置地址与所选方向不符")
			}
		}
		logf("%s 已核对 %d 个运行副本", resource, len(pods))
	}
	latest, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	if err := checkHeld(latest); err != nil {
		return err
	}
	watched := map[string]bool{}
	for r := range live {
		watched[r] = true
	}
	now := trackedControllers(latest)
	before, err := runtimeTopology(items, watched)
	if err != nil {
		return err
	}
	if after, err := runtimeTopology(latest, watched); err != nil || after != before || len(now) != len(live) {
		return errors.New("核对期间有组件或容器发生了变化，等发布完成后再核对")
	}
	for r := range now {
		if live[r] == nil {
			return errors.New("核对期间有组件或容器发生了变化，等发布完成后再核对")
		}
	}
	return recheck()
}
