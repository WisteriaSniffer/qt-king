package cutover

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/qtcfg"
)

// canned 按参数原样返回准备好的 kubectl 输出。清单只读，用不着会变化的替身集群。
type canned map[string]string

func (c canned) Run(_ context.Context, _ []byte, args ...string) ([]byte, error) {
	out, ok := c[strings.Join(args, " ")]
	if !ok {
		return nil, errors.New("没有准备的调用：" + strings.Join(args, " "))
	}
	return []byte(out), nil
}

func invNodeObj(name, ip string, labels ...string) Obj {
	l := map[string]any{"kubernetes.io/hostname": name}
	for _, k := range labels {
		key, value, found := strings.Cut(k, "=")
		if !found {
			value = "true"
		}
		l[key] = value
	}
	return Obj{"kind": "Node", "metadata": map[string]any{"name": name, "uid": "uid-node-" + name, "labels": l},
		"status": map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": ip}},
			"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}, "nodeInfo": map[string]any{"kubeletVersion": "v1.24.17+k3s1"}}}
}

// invApp 造一个引用指定配置的控制器，selector 写成 "键" 或 "键=值"。
func invApp(kindOf, name, cm string, replicas int, selector ...string) Obj {
	spec := template(cm, name)["spec"].(map[string]any)
	sel := map[string]any{}
	for _, k := range selector {
		key, value, found := strings.Cut(k, "=")
		if !found {
			value = "true"
		}
		sel[key] = value
	}
	spec["nodeSelector"] = sel
	o := Obj{"kind": kindOf, "metadata": meta(name), "spec": map[string]any{"replicas": float64(replicas), "template": map[string]any{"spec": spec}},
		"status": map[string]any{"readyReplicas": float64(replicas), "desiredNumberScheduled": float64(replicas), "numberReady": float64(replicas)}}
	if kindOf == "CronJob" {
		o["spec"] = map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{"spec": spec}}}}
	}
	return o
}

func invPodObj(name, node, ip string, hostNet bool, owner Obj, controller bool) Obj {
	ref := map[string]any{"kind": kind(owner), "name": name2(dict(owner, "metadata")), "uid": uid(owner)}
	if controller {
		ref["controller"] = true
	}
	spec := map[string]any{"nodeName": node, "containers": []any{map[string]any{"name": "c"}}}
	if hostNet {
		spec["hostNetwork"] = true
	}
	return Obj{"kind": "Pod", "metadata": map[string]any{"name": name, "uid": "uid-pod-" + name, "ownerReferences": []any{ref}}, "spec": spec,
		"status": map[string]any{"phase": "Running", "podIP": ip, "conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}}
}

func invEndpoints(name string, port int, pods ...Obj) Obj {
	var addresses []any
	for _, p := range pods {
		addresses = append(addresses, map[string]any{"ip": str(p, "status", "podIP"), "nodeName": str(p, "spec", "nodeName"),
			"targetRef": map[string]any{"kind": "Pod", "name": name2(dict(p, "metadata"))}})
	}
	return Obj{"kind": "Endpoints", "metadata": map[string]any{"name": name},
		"subsets": []any{map[string]any{"addresses": addresses, "ports": []any{map[string]any{"port": float64(port)}}}}}
}

// invFixture 是一个小环境：一个管理节点，两个 Java 节点（其中一个兼 Web），一个事件节点，一个基础节点。
type invFixture struct {
	nodes, objects []Obj
	configs        map[string]string
	env            string
}

func newInvFixture() *invFixture {
	f := &invFixture{env: envText, configs: map[string]string{"titan-java-config": javaText, "titan-php-config": phpText, "patrol-config": patrolText}}
	f.nodes = []Obj{invNodeObj("m1", "192.0.2.10", "node-role.kubernetes.io/control-plane"), invNodeObj("j1", "192.0.2.11", "qtsa-java", "qtsa-php"),
		invNodeObj("j2", "192.0.2.12", "qtsa-java"), invNodeObj("e1", "192.0.2.21", "qtsa-app"), invNodeObj("b1", "192.0.2.31", "qtsa-base", "ob.zone=zone1")}

	wisteria := invApp("Deployment", "titan-wisteria", "titan-java-config", 2, "qtsa-java")
	container := wisteria["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	container["readinessProbe"] = map[string]any{"initialDelaySeconds": 240.0, "periodSeconds": 30.0}
	container["livenessProbe"] = map[string]any{"initialDelaySeconds": 240.0, "periodSeconds": 60.0, "failureThreshold": 15.0}
	rs := Obj{"kind": "ReplicaSet", "metadata": map[string]any{"name": "titan-wisteria-6b48c59dd", "uid": "uid-rs-wisteria",
		"ownerReferences": []any{map[string]any{"kind": "Deployment", "name": "titan-wisteria", "uid": uid(wisteria), "controller": true}}}}
	user := invApp("Deployment", "titan-user-srv", "titan-java-config", 1, "qtsa-java")
	event := invApp("Deployment", "titan-event-srv", "titan-java-config", 1, "qtsa-app")
	// 这个 ReplicaSet 不在清单里，只能按名字回推到 Deployment。
	missing := Obj{"kind": "ReplicaSet", "metadata": map[string]any{"name": "titan-event-srv-69dd64878b", "uid": "uid-rs-gone"}}
	sh := invApp("StatefulSet", "titan-connect-sh", "titan-java-config", 1, "qtsa-java")
	sh["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["affinity"] = map[string]any{"nodeAffinity": map[string]any{
		"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{map[string]any{
			"matchExpressions": []any{map[string]any{"key": "kubernetes.io/hostname", "operator": "NotIn", "values": []any{"j1"}}}}}}}}
	web := invApp("DaemonSet", "titan-web", "titan-php-config", 1, "qtsa-php")
	cron := invApp("CronJob", "task", "patrol-config", 0, "qtsa-java")
	kafka := invApp("StatefulSet", "kafka", "other", 1, "qtsa-base")
	observer := Obj{"kind": "OBServer", "metadata": map[string]any{"name": "obcluster-1-zone1", "uid": "uid-observer"}}

	webPod := invPodObj("titan-web-djjzg", "j1", "192.0.2.11", true, web, true)
	obPod := invPodObj("obcluster-1-zone1", "b1", "192.0.2.31", true, observer, false)
	f.objects = []Obj{wisteria, rs, user, event, sh, web, cron, kafka,
		invPodObj("titan-wisteria-6b48c59dd-ffwqt", "j1", "198.51.100.101", false, rs, true),
		invPodObj("titan-wisteria-6b48c59dd-rhzpv", "j2", "198.51.100.102", false, rs, true),
		invPodObj("titan-user-srv-0", "j2", "198.51.100.103", false, user, true),
		invPodObj("titan-event-srv-69dd64878b-z52hn", "e1", "198.51.100.104", false, missing, true),
		invPodObj("titan-connect-sh-0", "j2", "192.0.2.12", true, sh, true),
		webPod, obPod,
		invPodObj("kafka-0", "b1", "198.51.100.105", false, kafka, true),
		{"kind": "Service", "metadata": map[string]any{"name": "ob-svc"}, "spec": map[string]any{"type": "ClusterIP", "clusterIP": "198.51.100.15",
			"ports": []any{map[string]any{"port": 2881.0}}}},
		invEndpoints("ob-svc", 2881, obPod),
		{"kind": "Service", "metadata": map[string]any{"name": "titan-web"}, "spec": map[string]any{"type": "ClusterIP", "clusterIP": "198.51.100.161",
			"ports": []any{map[string]any{"port": 80.0}}}},
		invEndpoints("titan-web", 80, webPod),
		{"kind": "Service", "metadata": map[string]any{"name": "ingress"}, "spec": map[string]any{"type": "NodePort", "clusterIP": "198.51.100.96",
			"ports": []any{map[string]any{"port": 80.0, "nodePort": 30595.0}}}},
	}
	return f
}

func (f *invFixture) cluster() *Cluster {
	items := func(v []Obj) string { b, _ := json.Marshal(Obj{"items": v}); return string(b) }
	one := func(v Obj) string { b, _ := json.Marshal(v); return string(b) }
	c := canned{"get namespace/qtsa -o json": one(Obj{"metadata": map[string]any{"uid": "uid-ns"}}), "get nodes -o json": items(f.nodes),
		"get " + inventoryGroup + " -o json":  items(f.objects),
		"get configmap/" + EnvCM + " -o json": one(Obj{"data": map[string]any{"titan-env.yml": f.env}})}
	for cm, text := range f.configs {
		c["get configmap/"+cm+" -o json"] = one(Obj{"data": map[string]any{qtcfg.Files[cm]: text}})
	}
	return &Cluster{R: c, Namespace: "qtsa"}
}

func invConfig(t *testing.T) *config.Config {
	return &config.Config{Home: t.TempDir(), Namespace: "qtsa", CEEndpoint: "ob-svc:2881", AppHost: "203.0.113.44", AppPort: 2883, AppLogin: "qtapp@csqt#tgbs",
		AppPassword: "app-secret-pw", CEAppPassword: "ce-app-secret-pw",
		CE: config.Side{Host: "198.51.100.15", Port: 2881, Tenant: "qt", User: "root", Password: "ce-secret-pw"},
		EE: config.Side{Host: "203.0.113.44", Port: 2883, Tenant: "csqt", Cluster: "tgbs", User: "root", Password: "ee-secret-pw"}}
}

var invSite = Site{Version: "test", Now: time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC), Host: "mgmt", Source: "192.0.2.10"}

func invText(t *testing.T, f *invFixture, cfg *config.Config, site Site) string {
	t.Helper()
	text, err := Inventory(context.Background(), f.cluster(), cfg, site)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

// section 取出一个二级标题下的内容。
func section(t *testing.T, text, title string) string {
	t.Helper()
	_, rest, found := strings.Cut(text, "\n## "+title+"\n")
	if !found {
		t.Fatalf("清单里没有“%s”一节", title)
	}
	body, _, _ := strings.Cut(rest, "\n## ")
	return body
}

func TestInventoryListsSourcesFromWhereWorkloadsCanRun(t *testing.T) {
	f := newInvFixture()
	// 事件服务此刻没有 Pod。它能调度到的节点仍然要放通，否则它下次启动就连不上企业版。
	var kept []Obj
	for _, o := range f.objects {
		if name(o) != "titan-event-srv-69dd64878b-z52hn" {
			kept = append(kept, o)
		}
	}
	f.objects = kept
	sources := section(t, invText(t, f, invConfig(t), invSite), "要放通到企业版的源地址")
	for _, want := range []string{
		"| 192.0.2.10 | 节点 m1，管理机 | 203.0.113.44:2883 | qt-king 的同步和核对 |",
		"| 192.0.2.11 | 节点 j1 | 203.0.113.44:2883 | 可以调度 4 个连库组件，现有连库 Pod 2 个 |",
		"| 192.0.2.12 | 节点 j2 | 203.0.113.44:2883 | 可以调度 4 个连库组件，现有连库 Pod 3 个 |",
		"| 192.0.2.21 | 节点 e1 | 203.0.113.44:2883 | 可以调度 1 个连库组件，现有连库 Pod 0 个 |",
		"| 192.0.2.31 | b1 | ob.zone=zone1、qtsa-base |",
	} {
		if !strings.Contains(sources, want) {
			t.Errorf("缺少：%s\n%s", want, sources)
		}
	}
	need, _, _ := strings.Cut(sources, "不需要放通的节点")
	if strings.Contains(need, "192.0.2.31") {
		t.Errorf("基础节点上没有连库组件，不该列进要放通的地址：\n%s", need)
	}
}

func TestInventoryNamesTheManagementHostWhenItIsNotANode(t *testing.T) {
	f, cfg := newInvFixture(), invConfig(t)
	cfg.AppHost, cfg.AppPort = "192.0.2.200", 3306 // 青藤经中转访问
	site := invSite
	site.Source = "198.51.100.7"
	text := invText(t, f, cfg, site)
	sources := section(t, text, "要放通到企业版的源地址")
	for _, want := range []string{"| 198.51.100.7 | 管理机 mgmt | 203.0.113.44:2883 | qt-king 的同步和核对 |", "| 192.0.2.11 | 节点 j1 | 192.0.2.200:3306 |"} {
		if !strings.Contains(sources, want) {
			t.Errorf("缺少：%s\n%s", want, sources)
		}
	}
	if !strings.Contains(text, "与 qt-king 用的入口不同，青藤经这个地址中转") {
		t.Error("没有说明青藤用的是中转地址")
	}
	site.Source = ""
	if sources = section(t, invText(t, f, cfg, site), "要放通到企业版的源地址"); !strings.Contains(sources, "ip route get 203.0.113.44") {
		t.Errorf("取不到源地址时应告诉操作人怎么查：\n%s", sources)
	}
}

func TestInventoryOrdersAreTheOnesTheSwitchUses(t *testing.T) {
	f := newInvFixture()
	text := invText(t, f, invConfig(t), invSite)
	body := section(t, text, "连库组件")
	wantStop := []string{"cronjob/task", "daemonset/titan-web", "statefulset/titan-connect-sh", "deployment/titan-event-srv", "deployment/titan-user-srv", Wisteria}
	wantResume := []string{Wisteria, "deployment/titan-user-srv", "deployment/titan-event-srv", "statefulset/titan-connect-sh", "daemonset/titan-web", "cronjob/task"}
	numbered := func(part string) (got []string) {
		for _, line := range strings.Split(part, "\n") {
			if _, rest, ok := strings.Cut(line, ". `"); ok {
				got = append(got, rest[:strings.Index(rest, "`")])
			}
		}
		return got
	}
	_, orders, _ := strings.Cut(body, "### 停止顺序")
	stopPart, resumePart, _ := strings.Cut(orders, "### 恢复顺序")
	if got := numbered(stopPart); !reflect.DeepEqual(got, wantStop) {
		t.Errorf("停止顺序 %v", got)
	}
	if got := numbered(resumePart); !reflect.DeepEqual(got, wantResume) {
		t.Errorf("恢复顺序 %v", got)
	}
	// 清单和切换用的是同一个排序：把同一组对象存成快照再问一遍。
	dest := t.TempDir()
	if err := writeJSON(filepath.Join(dest, "objects.json"), f.objects); err != nil {
		t.Fatal(err)
	}
	stop, resume, _, err := Orders(dest)
	if err != nil || !reflect.DeepEqual(stop, wantStop) || !reflect.DeepEqual(resume, wantResume) {
		t.Errorf("切换的顺序 %v / %v：%v", stop, resume, err)
	}
	for _, want := range []string{"1. `cronjob/task`：暂停", "`daemonset/titan-web`：加一个没有节点满足的节点选择条件", "`deployment/titan-wisteria`：副本数 2 → 0",
		"1. `deployment/titan-wisteria`：副本数恢复为 2", "就绪：启动 240 秒后开始，每 30 秒一次；存活：启动 240 秒后开始，每 60 秒一次，连续 15 次不通过就重启",
		"全部拉起之后再统一等就绪"} {
		if !strings.Contains(body, want) {
			t.Errorf("缺少：%s", want)
		}
	}
}

func TestInventoryFollowsOwnersAffinityAndHostNetwork(t *testing.T) {
	text := invText(t, newInvFixture(), invConfig(t), invSite)
	for _, want := range []string{
		// 经 ReplicaSet 归到 Deployment；ReplicaSet 读不到时按名字回推；自定义资源的属主照原样写。
		"| `deployment/titan-wisteria` | titan-wisteria-6b48c59dd-ffwqt | 198.51.100.101 | 就绪 | 是 |",
		"| `deployment/titan-event-srv` | titan-event-srv-69dd64878b-z52hn | 198.51.100.104 | 就绪 | 是 |",
		"| `observer/obcluster-1-zone1` | obcluster-1-zone1 | 主机网络 | 就绪 | — |",
		"| `statefulset/kafka` | kafka-0 | 198.51.100.105 | 就绪 | — |",
		// 节点亲和把 connect-sh 限制在 j2。
		"| `statefulset/titan-connect-sh` | 1/1 | 3 | 4 | qtsa-java、另有节点亲和条件：j2 | j2（192.0.2.12） |",
		// 主机网络的 Pod 没有声明端口，端口来自转发到它的服务。
		"| `daemonset/titan-web` | 主机网络 | 192.0.2.11 | 80 | 是 |",
		"| `observer/obcluster-1-zone1` | 主机网络 | 192.0.2.31 | 2881 | — |",
		"| 服务 `ingress` | 节点端口 | 全部节点 | 30595（转到服务端口 80） | — |",
		"| 青藤连 CE | ob-svc:2881 | 服务 ob-svc，集群地址 198.51.100.15；后端 1 个：obcluster-1-zone1（b1 192.0.2.31） |",
		"| ob-svc | ClusterIP | 198.51.100.15 | 2881 | observer/obcluster-1-zone1×1 |",
		"| j1 | 192.0.2.11 | — | qtsa-java、qtsa-php | 就绪 | 2 | 2 | 4 |",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("缺少：%s", want)
		}
	}
	if !strings.Contains(section(t, text, "不连库的组件"), "`statefulset/kafka`") || strings.Contains(section(t, text, "不连库的组件"), "titan-wisteria") {
		t.Error("不连库的组件一节分错了")
	}
}

func TestInventoryReportsWhereQingtengPointsAndKeepsSecretsOut(t *testing.T) {
	f, cfg := newInvFixture(), invConfig(t)
	text := invText(t, f, cfg, invSite)
	if !strings.Contains(text, "| 青藤现在连的数据库 | CE（ob-svc:2881，登录名 root@qt） |") || !strings.Contains(text, "| 进行中的切换 | 没有 |") {
		t.Errorf("指向 CE 时的摘要不对：\n%s", text[:600])
	}
	for _, secret := range []string{"ce-secret-pw", "ee-secret-pw", "app-secret-pw", "ce-app-secret-pw", "secret_ref"} {
		if strings.Contains(text, secret) {
			t.Errorf("清单里出现了口令或密文引用 %q", secret)
		}
	}

	// 三份配置都指向 APP_HOST:APP_PORT，登录名也换了。
	point := strings.NewReplacer("ob-svc:2881", "203.0.113.44:2883", "mysql.ip=ob-svc", "mysql.ip=203.0.113.44", "mysql.port=2881", "mysql.port=2883",
		"ip=ob-svc", "ip=203.0.113.44", "port=2881", "port=2883")
	for cm, v := range f.configs {
		f.configs[cm] = point.Replace(v)
	}
	f.env = strings.Replace(envText, "root@qt", "qtapp@csqt#tgbs", 1)
	if err := os.MkdirAll(filepath.Join(cfg.Home, "state"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(cfg.Home, "state", "cutover.json"), Record{Snapshot: "/data/king/snapshots/ce-1", ChangeID: "c", NamespaceUID: "uid-ns", Cycle: "y", Phase: "ee"}); err != nil {
		t.Fatal(err)
	}
	text = invText(t, f, cfg, invSite)
	if !strings.Contains(text, "| 青藤现在连的数据库 | 企业版（203.0.113.44:2883，登录名 qtapp@csqt#tgbs） |") || !strings.Contains(text, "| 进行中的切换 | 有，阶段 ee，快照 /data/king/snapshots/ce-1。") {
		t.Errorf("指向企业版时的摘要不对：\n%s", text[:700])
	}

	// 发布到一半：有的配置已经换了，有的没有。
	f.configs["titan-php-config"] = phpText
	if text = invText(t, f, cfg, invSite); !strings.Contains(text, "三份配置不一致，或者指向的不是 .env 里的地址：203.0.113.44:2883、ob-svc:2881") {
		t.Errorf("配置不一致时应当列出实际的地址：\n%s", text[:700])
	}
}

func TestNodeAffinityOperators(t *testing.T) {
	labels := map[string]string{"zone": "a", "rank": "5"}
	for _, c := range []struct {
		op     string
		key    string
		values []any
		want   bool
	}{
		{"In", "zone", []any{"a", "b"}, true}, {"In", "zone", []any{"b"}, false}, {"In", "absent", []any{"a"}, false},
		{"NotIn", "zone", []any{"b"}, true}, {"NotIn", "zone", []any{"a"}, false}, {"NotIn", "absent", []any{"a"}, true},
		{"Exists", "zone", nil, true}, {"Exists", "absent", nil, false}, {"DoesNotExist", "absent", nil, true}, {"DoesNotExist", "zone", nil, false},
		{"Gt", "rank", []any{"3"}, true}, {"Gt", "rank", []any{"5"}, false}, {"Lt", "rank", []any{"9"}, true}, {"Lt", "zone", []any{"9"}, false},
	} {
		got, err := requirement(Obj{"key": c.key, "operator": c.op, "values": c.values}, labels)
		if err != nil || got != c.want {
			t.Errorf("%s %s %v：%v，%v", c.key, c.op, c.values, got, err)
		}
	}
	if _, err := requirement(Obj{"key": "zone", "operator": "Near"}, labels); err == nil {
		t.Error("不认识的条件应当报错，不能当成符合或不符合")
	}
	// 不认识的条件让整份清单失败，而不是悄悄漏掉一个节点。
	f := newInvFixture()
	f.objects[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["affinity"] = map[string]any{"nodeAffinity": map[string]any{
		"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{map[string]any{
			"matchExpressions": []any{map[string]any{"key": "zone", "operator": "Near"}}}}}}}
	if _, err := Inventory(context.Background(), f.cluster(), invConfig(t), invSite); err == nil || !strings.Contains(err.Error(), "deployment/titan-wisteria") {
		t.Errorf("应当指出是哪个组件的条件认不出来：%v", err)
	}
}
