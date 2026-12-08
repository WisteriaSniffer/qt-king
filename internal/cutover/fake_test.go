package cutover

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/qtcfg"
	"qt-king/internal/record"
)

// fakeKube 模拟一个小型的青藤命名空间：五个配置对象、几种组件，以及控制器按副本数生成 Pod 的行为。
// 每个组件的 Pod 在启动时“渲染”当时的活动配置，各个探针核对的就是这份渲染结果。
type fakeKube struct {
	t          *testing.T
	objects    map[string]Obj
	loaded     map[string][]string // 组件 -> 启动时渲染的 [ip, port, 节点, 登录名]
	patches    []string
	calls      []string
	failPatch  string // 这个对象的下一次补丁失败
	upgradeLog string
	markErr    error
	onEnvPatch func()
	ceReply    string
	badINI     bool
	iniProblem string // Web 探针报出的那一项
	webDB      string
	probeReply string
	scheduler  schedulerState
	jobLog     string
	execErr    map[string]error  // Pod 名 -> exec 失败
	notReady   map[string]bool   // Pod 名 -> 没有就绪
	needs      map[string]string // 组件 -> 它启动时依赖的组件；被依赖的没有副本时它起不来
}

func meta(name string) map[string]any {
	return map[string]any{"name": name, "uid": "uid-" + name, "resourceVersion": "1", "generation": 1.0}
}

func template(cm string, containers ...string) Obj {
	var cs []any
	for _, c := range containers {
		cs = append(cs, map[string]any{"name": c, "image": "registry/" + c + ":3.4.1.69-hive-20261104185625"})
	}
	return Obj{"spec": map[string]any{"containers": cs, "volumes": []any{map[string]any{"name": "cfg", "configMap": map[string]any{"name": cm}}}}}
}

const (
	javaText   = "mysql.type=oceanbase\r\nmysql.cluster=true\r\nmysql.ip=ob-svc\r\nmysql.port=2881\r\nmysql.clusterNodes=ob-svc:2881\r\nmysql.password={{ secret_ref }}\r\n"
	phpText    = "db.web.ip=ob-svc\ndb.web.port=2881\ndb.agent_monitor.ip=ob-svc\ndb.agent_monitor.port=2881\n"
	patrolText = "other:\n  addr: independent:9000\napplication:\n  mysqlConfig:\n    addr: 'tcp://ob-svc:2881/db' # reference\n    password: '{{ secret_ref }}'\n"
	envText    = "# 产品环境\nmysql_username: root@qt\nmysql_port: 2881\n"
)

func cipherOf(password string) string {
	return base64.StdEncoding.EncodeToString([]byte("enc:" + password))
}

func newFakeKube(t *testing.T) *fakeKube {
	f := &fakeKube{t: t, objects: map[string]Obj{}, loaded: map[string][]string{}, upgradeLog: "1700000000", execErr: map[string]error{},
		ceReply: "4.2.0.0\t5.7.25-OceanBase_CE-v4.2.0.0\tqt\troot\n", probeReply: "4.2.5.7\t5.7.25-OceanBase-v4.2.5.7\tcsqt\tqtapp\n"}
	add := func(kind, name string, rest Obj) {
		o := Obj{"kind": kind, "metadata": meta(name)}
		for k, v := range rest {
			o[k] = v
		}
		f.objects[strings.ToLower(kind)+"/"+name] = o
	}
	for cm, text := range map[string]string{"titan-java-config": javaText, "titan-php-config": phpText, "patrol-config": patrolText} {
		add("ConfigMap", cm, Obj{"data": map[string]any{qtcfg.Files[cm]: text, "sibling": "preserve"}})
	}
	add("ConfigMap", EnvCM, Obj{"data": map[string]any{"titan-env.yml": envText}})
	add("ConfigMap", "titan-app-version", Obj{"data": map[string]any{"titan-app-version": "3.4.1.69-hive-20261104185625"}})
	add("Secret", DBSecret, Obj{"data": map[string]any{"mysql_passwd": cipherOf("ce-secret"), "pbeconfig": base64.StdEncoding.EncodeToString([]byte("pbe"))}})
	add("Namespace", "qtsa", nil)
	add("Node", "n", Obj{"status": map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "192.0.2.11"}}}})
	add("Service", "ob-svc", Obj{"spec": map[string]any{"clusterIP": "198.51.100.15"}})
	add("Deployment", "titan-wisteria", Obj{"spec": map[string]any{"replicas": 1.0, "template": template("titan-java-config", "titan-wisteria")}})
	add("Deployment", "titan-user-srv", Obj{"spec": map[string]any{"replicas": 2.0, "template": template("titan-java-config", "titan-user-srv")}})
	add("StatefulSet", "titan-job-srv", Obj{"spec": map[string]any{"replicas": 1.0, "template": template("titan-java-config", "titan-job-srv")}})
	add("Deployment", "titan-patrol", Obj{"spec": map[string]any{"replicas": 1.0, "template": template("patrol-config", "titan-patrol", "titan-mss-connector")}})
	add("DaemonSet", "titan-web", Obj{"spec": map[string]any{"template": template("titan-php-config", "titan-web")}})
	add("CronJob", "task", Obj{"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{"template": template("patrol-config", "task")}}}})
	add("Deployment", "db-controller", Obj{"spec": map[string]any{"replicas": 1.0, "template": template("other", "x")}})
	backup := Obj{"spec": map[string]any{"containers": []any{map[string]any{"name": "titan-backup", "image": "registry/titan-backup:1",
		"volumeMounts": []any{map[string]any{"name": "dfs", "mountPath": "/data/titan-dfs"}}}},
		"volumes": []any{map[string]any{"name": "dfs", "persistentVolumeClaim": map[string]any{"claimName": "titan-dfs"}}}}}
	add("Deployment", "titan-backup", Obj{"spec": map[string]any{"replicas": 1.0, "template": backup}})
	for _, r := range f.controllers() {
		f.render(r)
	}
	return f
}

func (f *fakeKube) controllers() []string {
	var out []string
	for r, o := range f.objects {
		if k := kind(o); k == "Deployment" || k == "StatefulSet" || k == "DaemonSet" {
			out = append(out, r)
		}
	}
	return out
}

func (f *fakeKube) value(object string) string {
	return str(f.objects[objectRef(object)], "data", keyOf(object))
}

func objectRef(object string) string {
	if object == DBSecret {
		return "secret/" + object
	}
	return "configmap/" + object
}

// render 记下一个组件此刻启动会加载到的数据库地址和登录名。
func (f *fakeKube) render(controller string) {
	data := map[string]string{}
	for cm := range qtcfg.Files {
		data[cm] = f.value(cm)
	}
	java, _, _, err := dbFields(data)
	if err != nil {
		f.t.Fatal(err)
	}
	login, _ := loginEnv(f.value(EnvCM), "")
	f.loaded[controller] = append(java, login)
}

func (f *fakeKube) replicas(o Obj) int {
	if kind(o) == "DaemonSet" {
		if has(o, "spec", "template", "spec", "nodeSelector", hold) {
			return 0
		}
		return 2
	}
	return num(o, 1, "spec", "replicas")
}

// items 生成控制器的状态以及它们名下的 ReplicaSet 和 Pod。
func (f *fakeKube) items() []any {
	var out []any
	for r, o := range f.objects {
		switch kind(o) {
		case "Deployment", "StatefulSet", "DaemonSet":
		case "CronJob", "Service":
			out = append(out, o)
			continue
		default:
			continue
		}
		n := f.replicas(o)
		gen := dig(o, "metadata", "generation")
		up := n
		if dep := f.needs[r]; dep != "" && f.replicas(f.objects[dep]) == 0 {
			up = 0
		}
		status := map[string]any{"replicas": float64(n), "readyReplicas": float64(up), "updatedReplicas": float64(n), "observedGeneration": gen}
		owner := uid(o)
		if kind(o) == "DaemonSet" {
			status = map[string]any{"desiredNumberScheduled": float64(n), "currentNumberScheduled": float64(n), "numberReady": float64(n),
				"updatedNumberScheduled": float64(n), "observedGeneration": gen}
		}
		o["status"] = status
		out = append(out, o)
		if kind(o) == "Deployment" {
			owner = "rs-" + uid(o)
			out = append(out, Obj{"kind": "ReplicaSet", "metadata": map[string]any{"name": "rs-" + name(o), "uid": owner,
				"ownerReferences": []any{map[string]any{"controller": true, "uid": uid(o)}}}})
		}
		for i := 0; i < n; i++ {
			pod := fmt.Sprintf("%s-%d", name(o), i)
			ready := "True"
			if f.notReady[pod] || up == 0 {
				ready = "False"
			}
			out = append(out, Obj{"kind": "Pod", "spec": dig(o, "spec", "template", "spec"),
				"metadata": map[string]any{"name": pod, "uid": "uid-" + pod + "-" + fmt.Sprint(gen), "ownerReferences": []any{map[string]any{"controller": true, "uid": owner}}},
				"status": map[string]any{"phase": "Running", "conditions": []any{map[string]any{"type": "Ready", "status": ready}},
					"containerStatuses": []any{map[string]any{"name": "c", "containerID": "id-" + pod, "restartCount": 0.0}}}})
		}
		_ = r
	}
	return out
}

func (f *fakeKube) Run(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
	f.calls = append(f.calls, strings.Join(args[:min(len(args), 3)], " "))
	switch args[0] {
	case "create":
		var sec Obj
		if err := json.Unmarshal(stdin, &sec); err != nil {
			return nil, err
		}
		if f.objects[ref(sec)] != nil {
			return nil, errors.New("already exists")
		}
		f.objects[ref(sec)] = sec
		return nil, nil
	case "logs":
		return []byte(f.jobLog), nil
	case "get":
		return f.get(args[1:])
	case "exec":
		return f.exec(stdin, args[1:])
	case "patch":
		return f.patch(args[1:])
	}
	return nil, fmt.Errorf("测试没有预料到的 kubectl 命令：%v", args)
}

func (f *fakeKube) get(args []string) ([]byte, error) {
	resource := args[0]
	rest := strings.Join(args[1:], " ")
	switch {
	case strings.HasPrefix(resource, "secret/") && strings.Contains(rest, pairTemplate):
		sec := f.objects[resource]
		if sec == nil {
			return nil, nil
		}
		return []byte(str(sec, "data", "mysql_passwd") + "\n" + str(sec, "data", "pbeconfig")), nil
	case resource == "secret/"+DBSecret && strings.Contains(rest, "go-template"):
		s := f.objects[resource]
		return []byte(strings.Join([]string{uid(s), str(s, "metadata", "resourceVersion"), fmt.Sprint(flag(s, "immutable")), str(s, "data", "mysql_passwd")}, "\n")), nil
	case resource == "secret/"+DBSecret && strings.Contains(rest, "pbeconfig"):
		return []byte(str(f.objects[resource], "data", "pbeconfig")), nil
	case resource == "nodes" && strings.Contains(rest, "-l"):
		return nil, nil
	}
	var value any
	switch resource {
	case "configmaps":
		var items []any
		for _, o := range f.objects {
			if kind(o) == "ConfigMap" {
				items = append(items, o)
			}
		}
		value = map[string]any{"items": items}
	case "nodes":
		value = map[string]any{"items": []any{f.objects["node/n"]}}
	case group, runtimeGroup:
		value = map[string]any{"items": f.items()}
	default:
		f.items() // 刷新控制器的状态
		o, ok := f.objects[resource]
		if !ok {
			return nil, errors.New("NotFound " + resource)
		}
		value = o
	}
	if resource == "statefulset/obclient" && f.objects[resource] != nil {
		_ = f.items()
	}
	return json.Marshal(value)
}

func (f *fakeKube) exec(stdin []byte, args []string) ([]byte, error) {
	sep := 0
	for i, a := range args {
		if a == "--" {
			sep = i
			break // 命令自己的参数里也可能有 --
		}
	}
	var pod, container string
	for i := 0; i < sep; i++ {
		if args[i] == "-c" {
			container = args[i+1]
			i++
		} else if !strings.HasPrefix(args[i], "-") {
			pod = args[i]
		}
	}
	cmd := args[sep+1:]
	if err := f.execErr[pod]; err != nil {
		return nil, err
	}
	controller := ""
	for r := range f.loaded {
		if strings.HasPrefix(pod, strings.SplitN(r, "/", 2)[1]+"-") {
			controller = r
		}
	}
	if controller != "" && f.replicas(f.objects[controller]) == 0 {
		return nil, errors.New("pod no longer exists")
	}
	answer := func(ok bool) ([]byte, error) {
		if ok {
			return []byte("ok\n"), nil
		}
		return []byte("mismatch\n"), nil
	}
	loaded := f.loaded[controller]
	switch {
	case container == "obclient" && cmd[len(cmd)-1] == compareClientPassword:
		if string(stdin) != "ce-secret\n" {
			return nil, errors.New("mismatch")
		}
		return nil, nil
	case container == "obclient" && cmd[0] == "stat":
		return []byte("600"), nil
	case pod == "titan-deploy-0" && cmd[0] == "grep":
		return []byte("common_tag: 3.4.1.69-hive-20261104185625\n"), nil
	case pod == "titan-deploy-0" && cmd[len(cmd)-1] == readUpgradeMark:
		if f.markErr != nil {
			return nil, f.markErr
		}
		return []byte("123/" + f.upgradeLog + "/4\n"), nil
	case pod == "titan-deploy-0" && cmd[len(cmd)-1] == makeCipher:
		password, _, _ := strings.Cut(string(stdin), "\n")
		return []byte(cipherOf(password) + "\n"), nil
	case pod == "titan-deploy-0" && cmd[len(cmd)-1] == checkCipher:
		var in []string
		json.Unmarshal(stdin, &in)
		return answer(in[1] == cipherOf(in[0]) && in[2] == base64.StdEncoding.EncodeToString([]byte("pbe")))
	case len(cmd) > 2 && cmd[2] == "--defaults-file=/dev/stdin" || (len(cmd) > 3 && cmd[3] == "--defaults-file=/dev/stdin"):
		if !strings.Contains(string(stdin), "password=\"") {
			return nil, errors.New("口令没有经标准输入传入")
		}
		reply := f.probeReply
		if strings.Contains(strings.Join(cmd, " "), " -h ob-svc ") {
			reply = f.ceReply
		}
		for _, v := range cmd {
			if strings.HasPrefix(v, "--database=") {
				reply = strings.TrimSuffix(reply, "\n") + "\t" + strings.TrimPrefix(v, "--database=") + "\n"
			}
		}
		return []byte(reply), nil
	case cmd[0] == "python" && cmd[3] == sharedAuthProbe:
		return answer(true)
	case cmd[0] == "python" && cmd[3] == backupProbe:
		st := f.scheduler
		if st.Now == 0 {
			st = schedulerState{Started: 105, FileTime: 100, Now: 110, Backup: true, Clean: true, Schema: "qt"}
		}
		return json.Marshal(st)
	case cmd[0] == "python" && cmd[3] == javaProbe:
		var expected []string
		json.Unmarshal([]byte(cmd[5]), &expected)
		source := loaded
		if cmd[4] == sharedJSON {
			source = f.loaded[Wisteria] // 共享文件由 Wisteria 写出
		}
		ok := len(source) >= len(expected) && strings.Join(source[:len(expected)], ",") == strings.Join(expected, ",")
		after := any(nil)
		if cmd[6] == "scheduler" {
			after = true
		}
		return json.Marshal([]any{ok, 100, after})
	case cmd[0] == "/usr/local/php/bin/php" && cmd[2] == webINIProbe:
		if f.iniProblem != "" {
			return []byte("!" + f.iniProblem), nil
		}
		if !f.badINI {
			if f.webDB != "" {
				return json.Marshal(map[string]string{"titan": f.webDB})
			}
			return []byte(`{"titan":"qt"}`), nil
		}
		return answer(false)
	case cmd[0] == "/usr/local/php/bin/php":
		var expected []string
		json.Unmarshal([]byte(cmd[4]), &expected)
		want := []string{loaded[0], loaded[1], loaded[0], loaded[1], loaded[3], loaded[3]}
		return answer(strings.Join(expected, ",") == strings.Join(want, ","))
	case cmd[0] == "awk" && cmd[len(cmd)-2] == patrolProbe:
		return answer(cmd[2] == "wanted="+loaded[2] && cmd[4] == "wanted_login="+loaded[3])
	case cmd[0] == "awk" && cmd[len(cmd)-2] == mssProbe:
		return answer(container == "titan-mss-connector" && cmd[2] == "ip="+loaded[0] && cmd[4] == "port="+loaded[1] && cmd[6] == "eps="+loaded[2] && cmd[8] == "wanted_login="+loaded[3])
	}
	return nil, fmt.Errorf("测试没有预料到的容器内命令：%s %v", pod, cmd[:min(len(cmd), 3)])
}

func (f *fakeKube) patch(args []string) ([]byte, error) {
	resource := args[0]
	var file string
	for i, a := range args {
		if a == "--patch-file" {
			file = args[i+1]
		}
	}
	if f.failPatch == resource {
		f.failPatch = ""
		return nil, errors.New("kubectl patch：Conflict")
	}
	target := f.objects[resource]
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var ops []Obj
	json.Unmarshal(data, &ops)
	if str(ops[0], "op") != "test" || str(ops[0], "value") != str(target, "metadata", "resourceVersion") {
		return nil, errors.New("kubectl patch：Conflict")
	}
	wasRunning := f.replicas(target)
	for _, op := range ops[1:] {
		parts := strings.Split(strings.TrimPrefix(str(op, "path"), "/"), "/")
		var parent any = target
		for _, p := range parts[:len(parts)-1] {
			switch node := parent.(type) {
			case map[string]any:
				parent = node[strings.ReplaceAll(p, "~1", "/")]
			case []any:
				i, _ := strconv.Atoi(p)
				parent = node[i]
			}
		}
		last := strings.ReplaceAll(parts[len(parts)-1], "~1", "/")
		if str(op, "op") == "test" {
			if str(parent, last) != str(op, "value") {
				return nil, errors.New("patch test failed")
			}
			continue
		}
		if node, ok := parent.([]any); ok {
			i, _ := strconv.Atoi(last)
			node[i] = op["value"]
			continue
		}
		if str(op, "op") == "remove" {
			delete(parent.(map[string]any), last)
		} else {
			parent.(map[string]any)[last] = op["value"]
		}
	}
	m := target["metadata"].(map[string]any)
	version, _ := strconv.Atoi(m["resourceVersion"].(string))
	m["resourceVersion"] = strconv.Itoa(version + 1)
	if g, ok := m["generation"].(float64); ok {
		m["generation"] = g + 1
	}
	f.patches = append(f.patches, resource)
	if wasRunning == 0 && f.replicas(target) > 0 {
		f.render(resource) // 新启动的 Pod 加载此刻的活动配置
	}
	if resource == "configmap/"+EnvCM && f.onEnvPatch != nil {
		f.onEnvPatch()
	}
	return []byte(resource), nil
}

// fakeReplica 是同步引擎的替身。
type fakeReplica struct {
	ready       error
	finalErr    error
	rounds      int
	invalidated []string
	onFinal     func()
	audits      int
	auditErr    error
	budgetErr   error
	budgets     []bool

	// 反向同步：企业版期间 CE 是副本。
	reverseReady    error
	reverseFinalErr error
	reverseResets   int
	reverseFinals   int
	onReverseFinal  func()
}

func (r *fakeReplica) CheckFinalBudget(_ context.Context, reverse bool) error {
	r.budgets = append(r.budgets, reverse)
	return r.budgetErr
}

func (r *fakeReplica) Audit(context.Context, bool) error {
	r.audits++
	return r.auditErr
}

func (r *fakeReplica) StartReverse() error                { r.reverseResets++; return nil }
func (r *fakeReplica) ReverseReady(context.Context) error { return r.reverseReady }
func (r *fakeReplica) ReverseFinal(_ context.Context, cycle string) (string, error) {
	if cycle == "" {
		return "", errors.New("no cutover cycle")
	}
	if r.onReverseFinal != nil {
		r.onReverseFinal()
	}
	if r.reverseFinalErr != nil {
		return "reverse-failed", r.reverseFinalErr
	}
	r.reverseFinals++
	return fmt.Sprintf("reverse-%d", r.reverseFinals), nil
}

func (r *fakeReplica) Ready(context.Context) error { return r.ready }
func (r *fakeReplica) Final(ctx context.Context, cycle string) (string, error) {
	if cycle == "" {
		return "", errors.New("no cutover cycle")
	}
	if r.onFinal != nil {
		r.onFinal()
	}
	if r.finalErr != nil {
		return "", r.finalErr
	}
	r.rounds++
	return r.Last(ctx, false)
}
func (r *fakeReplica) Last(_ context.Context, reverse bool) (string, error) {
	if reverse {
		if r.reverseFinals == 0 {
			return "", errors.New("no successful reverse final")
		}
		return fmt.Sprintf("reverse-%d", r.reverseFinals), nil
	}
	return fmt.Sprintf("round-%d", r.rounds), nil
}
func (r *fakeReplica) Invalidate(reason string) error {
	r.invalidated = append(r.invalidated, reason)
	return nil
}

// fakeSide 是一端数据库的替身：身份、业务会话，以及带自增值的表。
type fakeSide struct {
	*dbtest.Fake
	next        map[string]uint64 // 表 -> 自增下一值
	objects     map[string]counter
	columnTypes map[string]string
	sessions    int // 还要报告几次“有会话”
}

func newSide(label, version, edition, tenant string, next map[string]uint64) *fakeSide {
	s := &fakeSide{next: next, objects: map[string]counter{}, columnTypes: map[string]string{}}
	s.Fake = &dbtest.Fake{Name: label, Handlers: []dbtest.Handler{
		{Match: "OB_VERSION()", Rows: dbtest.Rows(dbtest.Row(version, edition, tenant))},
		{Match: "SELECT TENANT_ID, CREATE_TIME", Rows: dbtest.Rows(dbtest.Row("1002", "2026-01-01 00:00:00"))},
		{Match: "GV$OB_PROCESSLIST", Fn: func(string) ([][]*string, error) {
			if s.sessions > 0 {
				s.sessions--
				return dbtest.Rows(dbtest.Row("qt", "root", 3)), nil
			}
			return nil, nil
		}},
		{Match: "SELECT COUNT(*) FROM oceanbase.DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row(0))},
		{Match: "o.LAST_DDL_TIME", Fn: func(string) ([][]*string, error) {
			var rows [][]*string
			for n := range s.next {
				obj, ok := s.objects[n]
				if !ok {
					obj = counter{ObjectID: "id-" + n, DDL: "2026-01-01 00:00:00"}
				}
				rows = append(rows, dbtest.Row(n, obj.ObjectID, obj.DDL))
			}
			return rows, nil
		}},
		{Match: "auto_increment", Fn: func(string) ([][]*string, error) {
			var rows [][]*string
			for name := range s.next {
				typ := s.columnTypes[name]
				if typ == "" {
					typ = "int"
				}
				rows = append(rows, dbtest.Row(name, strings.Fields(typ)[0], typ))
			}
			return rows, nil
		}},
		{Match: "SHOW CREATE TABLE", Fn: func(q string) ([][]*string, error) {
			name := strings.Trim(q[strings.LastIndex(q, ".")+1:], "`")
			ddl := "CREATE TABLE `" + name + "` (`id` int NOT NULL AUTO_INCREMENT) AUTO_INCREMENT_MODE = 'ORDER'"
			if s.next[name] > 1 {
				ddl = fmt.Sprintf("CREATE TABLE `%s` (`id` int NOT NULL AUTO_INCREMENT) AUTO_INCREMENT = %d AUTO_INCREMENT_MODE = 'ORDER'", name, s.next[name])
			}
			return dbtest.Rows(dbtest.Row(name, ddl)), nil
		}},
		{Match: "ALTER TABLE", Fn: func(q string) ([][]*string, error) {
			parts := strings.Fields(q)
			name := strings.Trim(parts[2][strings.LastIndex(parts[2], ".")+1:], "`")
			s.next[name], _ = strconv.ParseUint(parts[len(parts)-1], 10, 64)
			return nil, nil
		}},
	}}
	return s
}

type env struct {
	t       *testing.T
	logs    []string // 切换过程中输出的每一行
	kube    *fakeKube
	ce, ee  *fakeSide
	replica *fakeReplica
	sw      *Switch
	eeDown  error
}

func newEnv(t *testing.T) *env {
	home := t.TempDir()
	e := &env{t: t, kube: newFakeKube(t), replica: &fakeReplica{}}
	e.ce = newSide("CE", "4.2.0.0", "5.7.25-OceanBase_CE-v4.2.0.0", "qt", map[string]uint64{"t_agent": 500, "t_rule": 1})
	e.ee = newSide("EE", "4.2.5.7", "5.7.25-OceanBase-v4.2.5.7", "csqt", map[string]uint64{"t_agent": 480, "t_rule": 1})
	cfg := &config.Config{Home: home, Namespace: "qtsa", CEEndpoint: "ob-svc:2881", Schemas: []string{"qt"},
		CE:      config.Side{Label: "CE", Host: "192.0.2.1", Port: 2881, Tenant: "qt", User: "root", Password: "ce-secret", Version: "4.2.0.0"},
		EE:      config.Side{Label: "EE", Host: "203.0.113.44", Port: 2883, Tenant: "csqt", Cluster: "tgbs", User: "root", Version: "4.2.5.7"},
		AppHost: "198.51.100.231", AppPort: 3306, AppLogin: "qtapp@csqt#tgbs", AppPassword: "Fixture!Pass1", ProbeContainers: []string{"titan-backup-0/titan-backup", "obclient-0/obclient=obclient"}}
	cl := &Cluster{R: e.kube, Namespace: "qtsa"}
	dest := home + "/snapshots/s1"
	os.MkdirAll(home+"/snapshots", 0o700)
	ctx := context.Background()
	if err := Snapshot(ctx, cl, dest, cfg.CEEndpoint); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(dest, cfg.AppHost, cfg.AppPort); err != nil {
		t.Fatal(err)
	}
	cipher, err := MakeCipher(ctx, cl, cfg.AppPassword)
	if err != nil {
		t.Fatal(err)
	}
	if err := PrepareAuth(dest, cfg.AppLogin, cipher); err != nil {
		t.Fatal(err)
	}
	log, _ := record.OpenLog(home)
	clock := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	e.sw = &Switch{Cl: cl, Dest: dest, Home: home, Cfg: cfg, Replica: e.replica, Log: log, Execute: true,
		OpenApp: func(ctx context.Context, s config.Side) (db.Session, error) {
			if s.User != "root" || s.Password != "ce-secret" {
				return nil, errors.New("wrong CE application password")
			}
			return e.ce, nil
		},
		OpenCE:      func(context.Context) (db.Session, error) { return e.ce, nil },
		OpenEE:      func(context.Context) (db.Session, error) { return e.ee, e.eeDown },
		StopTimeout: time.Minute, SessionTimeout: time.Minute, HookWait: 45 * time.Second, ReadyTimeout: time.Minute, VerifyTimeout: time.Minute,
		Logf:  func(format string, args ...any) { e.logs = append(e.logs, fmt.Sprintf(format, args...)) },
		Sleep: func(d time.Duration) { clock = clock.Add(d) },
		Now:   func() time.Time { clock = clock.Add(time.Millisecond); return clock }}
	e.sw.OpenRecoveryCE = e.sw.OpenCE
	e.kube.patches, e.kube.calls = nil, nil
	return e
}

func (e *env) direction() string {
	java, _, _, _ := dbFields(map[string]string{"titan-java-config": e.kube.value("titan-java-config"), "titan-php-config": e.kube.value("titan-php-config"), "patrol-config": e.kube.value("patrol-config")})
	return java[2]
}
