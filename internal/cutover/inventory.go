package cutover

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/kube"
)

// 清单要读的对象。比快照多读 ReplicaSet，用来把 Pod 归到它的 Deployment。
const inventoryGroup = "deployments,statefulsets,daemonsets,cronjobs,jobs,replicasets,pods,services,endpoints"

// Site 是清单里来自管理机自身的信息。
type Site struct {
	Version string
	Now     time.Time
	Host    string // 管理机的主机名
	Source  string // 管理机访问企业版入口时系统选用的源地址，取不到时留空
}

// SourceTo 返回本机访问 addr 时系统选用的源地址。只查路由，不发包。
func SourceTo(addr string) string {
	c, err := net.Dial("udp", addr)
	if err != nil {
		return ""
	}
	defer c.Close()
	if a, ok := c.LocalAddr().(*net.UDPAddr); ok {
		return a.IP.String()
	}
	return ""
}

type invNode struct {
	name     string
	ip       string
	roles    []string
	labels   []string
	state    string
	taints   []string
	pods     []*invPod
	eligible int // 可以调度到这里的连库组件数
	tracked  int // 现在在这里的连库 Pod 数
}

type invPod struct {
	name, owner, ip, state string
	node                   *invNode
	hostNet, tracked       bool
	ports                  map[int]bool // 在节点地址上能访问到的端口
	hostPorts              map[int]bool
}

type invWorkload struct {
	ref         string
	obj         Obj
	tracked     bool
	want, ready int
	selector    string
	candidates  []*invNode
	pods        []*invPod
}

type inventory struct {
	nodes     []*invNode
	workloads map[string]*invWorkload
	owners    []string // 全部属主，控制器在前
	pods      map[string][]*invPod
	services  []Obj
	endpoints map[string]Obj
	stop      []string
	resume    []string
	unknown   []string
	version   string
}

// requirement 判断一条节点亲和条件，规则与 scripts/ee_access.sh 相同。
func requirement(r Obj, attributes map[string]string) (bool, error) {
	key, op := str(r, "key"), str(r, "operator")
	var values []string
	if raw, ok := r["values"].([]any); ok {
		for _, v := range raw {
			s, _ := v.(string)
			values = append(values, s)
		}
	}
	value, present := attributes[key]
	in := false
	for _, v := range values {
		in = in || (present && v == value)
	}
	switch op {
	case "Exists":
		return present, nil
	case "DoesNotExist":
		return !present, nil
	case "In":
		return in, nil
	case "NotIn":
		return !in, nil
	case "Gt", "Lt":
		if len(values) != 1 {
			break
		}
		actual, err1 := strconv.Atoi(value)
		limit, err2 := strconv.Atoi(values[0])
		if err1 != nil || err2 != nil {
			return false, nil
		}
		if op == "Gt" {
			return actual > limit, nil
		}
		return actual < limit, nil
	}
	return false, errors.New("无法识别节点亲和条件 " + op)
}

// schedulable 判断一个 Pod 模板按节点名、节点选择条件和必需的节点亲和能不能落到这个节点上。
// 不考虑污点、资源和 Pod 之间的亲和：清单要的是“可能从哪些地址出去”，宁可多列。
func schedulable(node Obj, spec Obj) (bool, error) {
	labels := map[string]string{}
	for k, v := range dict(node, "metadata", "labels") {
		labels[k], _ = v.(string)
	}
	if want := str(spec, "nodeName"); want != "" && want != name(node) {
		return false, nil
	}
	for k, v := range dict(spec, "nodeSelector") {
		if got, ok := labels[k]; !ok || got != v {
			return false, nil
		}
	}
	required := "requiredDuringSchedulingIgnoredDuringExecution"
	if !has(spec, "affinity", "nodeAffinity", required) {
		return true, nil
	}
	for _, term := range list(spec, "affinity", "nodeAffinity", required, "nodeSelectorTerms") {
		expressions, fields := list(term, "matchExpressions"), list(term, "matchFields")
		if len(expressions)+len(fields) == 0 {
			continue
		}
		all := true
		for _, r := range expressions {
			ok, err := requirement(r, labels)
			if err != nil {
				return false, err
			}
			all = all && ok
		}
		for _, r := range fields {
			ok, err := requirement(r, map[string]string{"metadata.name": name(node)})
			if err != nil {
				return false, err
			}
			all = all && ok
		}
		if all {
			return true, nil
		}
	}
	return false, nil
}

func controller(k string) bool {
	return k == "Deployment" || k == "StatefulSet" || k == "DaemonSet" || k == "CronJob"
}

// ownerRef 沿着属主关系往上找，返回 Pod 归属的组件，例如 deployment/titan-wisteria。
func ownerRef(o Obj, byUID map[string]Obj, deployments map[string]bool) string {
	for range 3 {
		refs := list(o, "metadata", "ownerReferences")
		if len(refs) == 0 {
			break
		}
		owner := refs[0]
		for _, r := range refs {
			if flag(r, "controller") {
				owner = r
				break
			}
		}
		parent, ok := byUID[str(owner, "uid")]
		if !ok {
			k, n := str(owner, "kind"), str(owner, "name")
			// ReplicaSet 读不到时，按 Deployment 给它起名的规则回推。
			if i := strings.LastIndex(n, "-"); k == "ReplicaSet" && i > 0 && deployments[n[:i]] {
				return "deployment/" + n[:i]
			}
			return strings.ToLower(k) + "/" + n
		}
		o = parent
	}
	return ref(o)
}

func podState(p Obj) string {
	switch phase := str(p, "status", "phase"); phase {
	case "Running":
		for _, c := range list(p, "status", "conditions") {
			if str(c, "type") == "Ready" && str(c, "status") == "True" {
				return "就绪"
			}
		}
		return "未就绪"
	case "Succeeded":
		return "已完成"
	case "Pending":
		return "等待启动"
	case "Failed":
		return "失败"
	default:
		return phase
	}
}

func ipLess(a, b string) bool {
	x, errX := netip.ParseAddr(a)
	y, errY := netip.ParseAddr(b)
	if errX == nil && errY == nil {
		return x.Less(y)
	}
	return a < b
}

func build(nodes, objects []Obj) (*inventory, error) {
	inv := &inventory{workloads: map[string]*invWorkload{}, pods: map[string][]*invPod{}, endpoints: map[string]Obj{}}
	byUID, deployments := map[string]Obj{}, map[string]bool{}
	for _, o := range objects {
		if uid(o) != "" {
			byUID[uid(o)] = o
		}
		if kind(o) == "Deployment" {
			deployments[name(o)] = true
		}
	}

	// 调度条件里用到的标签键，连同不带域名前缀的标签，是值得列出来的那些。
	used := map[string]bool{}
	for _, o := range objects {
		if !controller(kind(o)) {
			continue
		}
		spec := podSpec(o)
		for k := range dict(spec, "nodeSelector") {
			used[k] = true
		}
		for _, term := range list(spec, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms") {
			for _, r := range list(term, "matchExpressions") {
				used[str(r, "key")] = true
			}
		}
	}
	byName := map[string]*invNode{}
	for _, n := range nodes {
		node := &invNode{name: name(n), state: "未就绪"}
		var ips []string
		for _, a := range list(n, "status", "addresses") {
			if str(a, "type") == "InternalIP" {
				ips = append(ips, str(a, "address"))
			}
		}
		node.ip = strings.Join(ips, ",")
		for _, c := range list(n, "status", "conditions") {
			if str(c, "type") == "Ready" && str(c, "status") == "True" {
				node.state = "就绪"
			}
		}
		if flag(n, "spec", "unschedulable") {
			node.state += "，已停止调度"
		}
		for _, t := range list(n, "spec", "taints") {
			node.taints = append(node.taints, str(t, "key")+":"+str(t, "effect"))
		}
		for k, v := range dict(n, "metadata", "labels") {
			value, _ := v.(string)
			switch {
			case strings.HasPrefix(k, "node-role.kubernetes.io/"):
				node.roles = append(node.roles, strings.TrimPrefix(k, "node-role.kubernetes.io/"))
			case !strings.Contains(k, "/") || (used[k] && !strings.Contains(k, "kubernetes.io/")):
				if value == "true" {
					node.labels = append(node.labels, k)
				} else {
					node.labels = append(node.labels, k+"="+value)
				}
			}
		}
		sort.Strings(node.roles)
		sort.Strings(node.labels)
		if v := str(n, "status", "nodeInfo", "kubeletVersion"); v != "" {
			inv.version = v
		}
		inv.nodes = append(inv.nodes, node)
		byName[node.name] = node
	}
	sort.Slice(inv.nodes, func(i, j int) bool {
		if inv.nodes[i].ip != inv.nodes[j].ip {
			return ipLess(inv.nodes[i].ip, inv.nodes[j].ip)
		}
		return inv.nodes[i].name < inv.nodes[j].name
	})

	for _, o := range objects {
		switch kind(o) {
		case "Service":
			inv.services = append(inv.services, o)
		case "Endpoints":
			inv.endpoints[name(o)] = o
		}
		if !controller(kind(o)) {
			continue
		}
		w := &invWorkload{ref: ref(o), obj: o, tracked: tracked(o)}
		spec, st := dict(o, "spec"), dict(o, "status")
		switch kind(o) {
		case "Deployment", "StatefulSet":
			w.want, w.ready = num(spec, 1, "replicas"), num(st, 0, "readyReplicas")
		case "DaemonSet":
			w.want, w.ready = num(st, 0, "desiredNumberScheduled"), num(st, 0, "numberReady")
		}
		pod := podSpec(o)
		var parts []string
		for k, v := range dict(pod, "nodeSelector") {
			if s, _ := v.(string); s == "true" {
				parts = append(parts, k)
			} else {
				parts = append(parts, k+"="+s)
			}
		}
		sort.Strings(parts)
		if has(pod, "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution") {
			parts = append(parts, "另有节点亲和条件")
		}
		w.selector = strings.Join(parts, "、")
		for _, n := range nodes {
			ok, err := schedulable(n, pod)
			if err != nil {
				return nil, fmt.Errorf("%s：%w", w.ref, err)
			}
			if ok {
				w.candidates = append(w.candidates, byName[name(n)])
			}
		}
		sort.Slice(w.candidates, func(i, j int) bool { return ipLess(w.candidates[i].ip, w.candidates[j].ip) })
		if w.tracked {
			for _, n := range w.candidates {
				n.eligible++
			}
		}
		inv.workloads[w.ref] = w
	}
	sort.Slice(inv.services, func(i, j int) bool { return name(inv.services[i]) < name(inv.services[j]) })

	podsByName := map[string]*invPod{}
	for _, o := range objects {
		if kind(o) != "Pod" {
			continue
		}
		p := &invPod{name: name(o), owner: ownerRef(o, byUID, deployments), ip: str(o, "status", "podIP"), state: podState(o),
			node: byName[str(o, "spec", "nodeName")], hostNet: flag(o, "spec", "hostNetwork"), ports: map[int]bool{}, hostPorts: map[int]bool{}}
		if w := inv.workloads[p.owner]; w != nil {
			p.tracked = w.tracked
			w.pods = append(w.pods, p)
		} else {
			p.tracked = tracked(o)
		}
		for _, c := range list(o, "spec", "containers") {
			for _, port := range list(c, "ports") {
				if hp := num(port, 0, "hostPort"); hp != 0 && !p.hostNet {
					p.hostPorts[hp] = true
				}
				if cp := num(port, 0, "containerPort"); cp != 0 && p.hostNet {
					p.ports[cp] = true
				}
			}
		}
		if p.node != nil {
			p.node.pods = append(p.node.pods, p)
			if p.tracked && p.state != "已完成" && p.state != "失败" {
				p.node.tracked++
			}
		}
		inv.pods[p.owner] = append(inv.pods[p.owner], p)
		podsByName[p.name] = p
	}
	// 主机网络的 Pod 没有声明端口时，服务转发到它的端口就是节点地址上开着的端口。
	for _, e := range inv.endpoints {
		for _, subset := range list(e, "subsets") {
			for _, a := range append(list(subset, "addresses"), list(subset, "notReadyAddresses")...) {
				p := podsByName[str(a, "targetRef", "name")]
				if p == nil || !p.hostNet || str(a, "targetRef", "kind") != "Pod" {
					continue
				}
				for _, port := range list(subset, "ports") {
					if n := num(port, 0, "port"); n != 0 {
						p.ports[n] = true
					}
				}
			}
		}
	}
	for owner, pods := range inv.pods {
		sort.Slice(pods, func(i, j int) bool { return pods[i].name < pods[j].name })
		if inv.workloads[owner] == nil {
			inv.owners = append(inv.owners, owner)
		}
	}
	sort.Strings(inv.owners)
	var controllers []string
	for r := range inv.workloads {
		controllers = append(controllers, r)
	}
	sort.Strings(controllers)
	inv.owners = append(controllers, inv.owners...)
	for _, n := range inv.nodes {
		sort.Slice(n.pods, func(i, j int) bool {
			a, b := n.pods[i], n.pods[j]
			if a.tracked != b.tracked {
				return a.tracked
			}
			if a.owner != b.owner {
				return a.owner < b.owner
			}
			return a.name < b.name
		})
	}
	inv.stop, inv.resume, inv.unknown = ordersOf(objects)
	return inv, nil
}

func mdTable(b *strings.Builder, head []string, rows [][]string) {
	b.WriteString("| " + strings.Join(head, " | ") + " |\n|" + strings.Repeat("---|", len(head)) + "\n")
	for _, r := range rows {
		for i, cell := range r {
			if cell == "" {
				cell = "—"
			}
			r[i] = strings.ReplaceAll(cell, "|", "\\|")
		}
		b.WriteString("| " + strings.Join(r, " | ") + " |\n")
	}
	b.WriteString("\n")
}

func ports(set map[int]bool) string {
	var all []int
	for p := range set {
		all = append(all, p)
	}
	sort.Ints(all)
	var out []string
	for _, p := range all {
		out = append(out, strconv.Itoa(p))
	}
	return strings.Join(out, "、")
}

// where 把一组 Pod 写成“节点（地址）×数量”。
func where(pods []*invPod) string {
	count, order := map[*invNode]int{}, []*invNode{}
	pending := 0
	for _, p := range pods {
		if p.node == nil {
			pending++
			continue
		}
		if count[p.node] == 0 {
			order = append(order, p.node)
		}
		count[p.node]++
	}
	sort.Slice(order, func(i, j int) bool { return ipLess(order[i].ip, order[j].ip) })
	var out []string
	for _, n := range order {
		text := n.name + "（" + n.ip + "）"
		if count[n] > 1 {
			text += fmt.Sprintf("×%d", count[n])
		}
		out = append(out, text)
	}
	if pending > 0 {
		out = append(out, fmt.Sprintf("%d 个还没有分配节点", pending))
	}
	return strings.Join(out, "、")
}

func names(nodes []*invNode) string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.name)
	}
	return strings.Join(out, "、")
}

// probes 写出产品给主容器配的探针节奏，恢复后多久能就绪主要看它。
func probes(o Obj) string {
	var out []string
	for _, c := range list(podSpec(o), "containers") {
		if p := dict(c, "readinessProbe"); len(p) > 0 {
			out = append(out, fmt.Sprintf("就绪：启动 %d 秒后开始，每 %d 秒一次", num(p, 0, "initialDelaySeconds"), num(p, 10, "periodSeconds")))
		}
		if p := dict(c, "livenessProbe"); len(p) > 0 {
			out = append(out, fmt.Sprintf("存活：启动 %d 秒后开始，每 %d 秒一次，连续 %d 次不通过就重启",
				num(p, 0, "initialDelaySeconds"), num(p, 10, "periodSeconds"), num(p, 3, "failureThreshold")))
		}
		if len(out) > 0 {
			break
		}
	}
	return strings.Join(out, "；")
}

func (inv *inventory) replicas(w *invWorkload) string {
	if kind(w.obj) == "CronJob" {
		if flag(w.obj, "spec", "suspend") {
			return "已暂停"
		}
		return "按计划运行"
	}
	return fmt.Sprintf("%d/%d", w.ready, w.want)
}

// action 说明切换时怎样停、怎样恢复这个组件。
func (inv *inventory) action(resource string, stop bool) string {
	w := inv.workloads[resource]
	if w == nil {
		return ""
	}
	switch kind(w.obj) {
	case "CronJob":
		if stop {
			return "暂停"
		}
		return "恢复调度"
	case "DaemonSet":
		if stop {
			return fmt.Sprintf("加一个没有节点满足的节点选择条件，现有 %d 个 Pod 退出", w.want)
		}
		return "撤销这个选择条件，每个符合条件的节点重新起一个 Pod"
	}
	if stop {
		return fmt.Sprintf("副本数 %d → 0", w.want)
	}
	return fmt.Sprintf("副本数恢复为 %d", w.want)
}

// report 是正在写的那份清单。每一节一个方法，按 Inventory 里的顺序调用。
type report struct {
	b       strings.Builder
	inv     *inventory
	cfg     *config.Config
	site    Site
	app     string   // 青藤切换后连的地址，.env 里没有填时为空
	manager *invNode // 管理机同时是集群节点时指向它
}

// Inventory 生成这个环境此刻的地址清单：数据库地址、要放通的源地址、节点、每个地址上的 Pod、
// 连库组件和它们的停启顺序、对外端口和服务。只读集群，不含口令。
func Inventory(ctx context.Context, cl *Cluster, cfg *config.Config, site Site) (string, error) {
	nsUID, err := cl.UID(ctx)
	if err != nil {
		return "", err
	}
	nodes, err := cl.Items(ctx, "nodes")
	if err != nil {
		return "", err
	}
	objects, err := cl.Items(ctx, inventoryGroup)
	if err != nil {
		return "", err
	}
	active, err := kube.Endpoints(ctx, cl.R)
	if err != nil {
		return "", err
	}
	env, err := cl.Get(ctx, "configmap/"+EnvCM)
	if err != nil {
		return "", err
	}
	login, err := loginEnv(str(env, "data", authKeys[EnvCM]), "")
	if err != nil {
		return "", err
	}
	rec, err := LoadRecord(cfg.Home)
	if err != nil {
		return "", err
	}
	inv, err := build(nodes, objects)
	if err != nil {
		return "", err
	}

	app := ""
	if cfg.AppHost != "" && cfg.AppPort != 0 {
		app = net.JoinHostPort(cfg.AppHost, strconv.Itoa(cfg.AppPort))
	}
	seen, distinct := map[string]bool{}, []string{}
	for _, a := range active.All() {
		if !seen[strings.ToLower(a)] {
			seen[strings.ToLower(a)] = true
			distinct = append(distinct, a)
		}
	}
	direction := "三份配置不一致，或者指向的不是 .env 里的地址：" + strings.Join(distinct, "、")
	switch {
	case active.PointsAt(cfg.CEEndpoint):
		direction = "CE（" + cfg.CEEndpoint + "，登录名 " + login + "）"
	case app != "" && active.PointsAt(app):
		direction = "企业版（" + app + "，登录名 " + login + "）"
	}
	phase := "没有"
	if rec != nil {
		phase = "有，阶段 " + rec.Phase + "，快照 " + rec.Snapshot + "。组件的副本数和 Pod 以切换完成后为准"
	}
	r := &report{inv: inv, cfg: cfg, site: site, app: app}
	for _, n := range inv.nodes {
		if site.Source != "" && n.ip == site.Source {
			r.manager = n
		}
	}
	r.summary(nsUID, direction, phase)
	r.databases()
	r.sources()
	r.nodes()
	r.workloads()
	r.exposed()
	r.podsByAddress()
	r.others()
	r.services()
	return r.b.String(), nil
}

// summary 写标题和摘要表。
func (r *report) summary(nsUID, direction, phase string) {
	fmt.Fprintf(&r.b, "# 环境清单：%s（管理机 %s）\n\n", r.cfg.Namespace, r.site.Host)
	fmt.Fprintf(&r.b, "由 `qt-king inventory` 在 %s 生成，程序版本 `%s`。只读集群，不含口令。\n\n", r.site.Now.Format("2006-01-02 15:04:05 -0700"), r.site.Version)
	r.b.WriteString("清单记的是这一刻的状态。组件每次重启后 Pod 的名字和地址都会变，节点、标签和可调度范围一般不变。环境有变动或者切换前后，重新生成一份。\n\n")

	host := r.site.Host
	switch {
	case r.site.Source == "":
		host += "（没有取到访问企业版入口的源地址）"
	case r.manager != nil:
		host += "，访问企业版入口的源地址 " + r.site.Source + "，同时是集群节点 " + r.manager.name
	default:
		host += "，访问企业版入口的源地址 " + r.site.Source + "，不是集群节点"
	}
	mdTable(&r.b, []string{"项目", "值"}, [][]string{
		{"命名空间", r.cfg.Namespace + "（UID " + nsUID + "）"},
		{"Kubernetes", strings.TrimPrefix(fmt.Sprintf("%s，%d 个节点", r.inv.version, len(r.inv.nodes)), "，")},
		{"管理机", host},
		{"青藤现在连的数据库", direction},
		{"进行中的切换", phase},
	})
}

// databases 写“数据库地址”一节。
func (r *report) databases() {
	r.b.WriteString("## 数据库地址\n\n")
	ceNote := "配置里写的不是本命名空间的服务名"
	if h, _, err := net.SplitHostPort(r.cfg.CEEndpoint); err == nil {
		svc := strings.Split(h, ".")[0]
		for _, s := range r.inv.services {
			if name(s) != svc {
				continue
			}
			ceNote = "服务 " + svc + "，集群地址 " + str(s, "spec", "clusterIP")
			var backends []string
			for _, subset := range list(r.inv.endpoints[svc], "subsets") {
				for _, a := range list(subset, "addresses") {
					backends = append(backends, str(a, "targetRef", "name")+"（"+str(a, "nodeName")+" "+str(a, "ip")+"）")
				}
			}
			sort.Strings(backends)
			if len(backends) > 0 {
				ceNote += fmt.Sprintf("；后端 %d 个：%s", len(backends), strings.Join(backends, "、"))
			} else {
				ceNote += "；现在没有就绪的后端"
			}
		}
	}
	eeNote := "租户 " + r.cfg.EE.Tenant
	if r.cfg.EE.Cluster != "" {
		eeNote += "，集群 " + r.cfg.EE.Cluster
	}
	appAddr, appNote := "还没有填写", "在 .env 里填 APP_HOST、APP_PORT、APP_LOGIN。直连时与企业版入口相同"
	if r.app != "" {
		appAddr, appNote = r.app, "登录名 "+r.cfg.AppLogin
		if r.cfg.AppLogin == "" {
			appNote = "APP_LOGIN 还没有填写"
		}
		if r.app != r.cfg.EE.Addr() {
			appNote += "。与 qt-king 用的入口不同，青藤经这个地址中转"
		}
	}
	mdTable(&r.b, []string{"用途", "地址", "说明"}, [][]string{
		{"青藤连 CE", r.cfg.CEEndpoint, ceNote},
		{"qt-king 连 CE", r.cfg.CE.Addr(), "租户 " + r.cfg.CE.Tenant},
		{"qt-king 连企业版", r.cfg.EE.Addr(), eeNote},
		{"青藤切换后连企业版", appAddr, appNote},
	})
}

// sources 写“要放通到企业版的源地址”一节。
func (r *report) sources() {
	r.b.WriteString("## 要放通到企业版的源地址\n\n")
	target := r.app
	if target == "" {
		target = r.cfg.EE.Addr()
		r.b.WriteString("`.env` 里还没有填 APP_HOST 和 APP_PORT，下面节点的目标按直连企业版入口列出。经管理机中转时，节点的目标是中转地址。\n\n")
	}
	r.b.WriteString("节点一栏按连库组件**可以调度到**哪些节点推出，不只看现在哪里有 Pod：组件重启后可能落到同一组里的另一个节点。" +
		"判断只用节点名、节点选择条件和必需的节点亲和，规则与 `scripts/ee_access.sh` 相同。放通之后用这个脚本从每个出口实测。\n\n")
	var need, spare [][]string
	managerListed := false
	for _, n := range r.inv.nodes {
		var who, to, why []string
		who = append(who, "节点 "+n.name)
		if n == r.manager {
			managerListed = true
			who = append(who, "管理机")
			to = append(to, r.cfg.EE.Addr())
			why = append(why, "qt-king 的同步和核对")
		}
		if n.eligible > 0 || n.tracked > 0 {
			if len(to) == 0 || to[0] != target {
				to = append(to, target)
			}
			why = append(why, fmt.Sprintf("可以调度 %d 个连库组件，现有连库 Pod %d 个", n.eligible, n.tracked))
		}
		if len(to) == 0 {
			spare = append(spare, []string{n.ip, n.name, strings.Join(append(append([]string{}, n.roles...), n.labels...), "、")})
			continue
		}
		need = append(need, []string{n.ip, strings.Join(who, "，"), strings.Join(to, "、"), strings.Join(why, "；")})
	}
	if !managerListed {
		source := r.site.Source
		if source == "" {
			source = "在管理机上执行 `ip route get " + r.cfg.EE.Host + "` 查看"
		}
		need = append([][]string{{source, "管理机 " + r.site.Host, r.cfg.EE.Addr(), "qt-king 的同步和核对"}}, need...)
	}
	mdTable(&r.b, []string{"源地址", "是谁", "目标", "原因"}, need)
	if len(spare) > 0 {
		r.b.WriteString("不需要放通的节点（没有连库组件可以调度到，现在也没有连库 Pod）：\n\n")
		mdTable(&r.b, []string{"地址", "节点", "角色和标签"}, spare)
	}
	var tainted []string
	for _, n := range r.inv.nodes {
		if len(n.taints) > 0 {
			tainted = append(tainted, n.name+"（"+strings.Join(n.taints, "、")+"）")
		}
	}
	if len(tainted) > 0 {
		r.b.WriteString("有节点带污点：" + strings.Join(tainted, "、") + "。上面的判断没有考虑污点和容忍，带污点的节点可能多列了，以实测为准。\n\n")
	}
}

// nodes 写“节点”一节。
func (r *report) nodes() {
	var rows [][]string
	r.b.WriteString("## 节点\n\n")
	for _, n := range r.inv.nodes {
		running := 0
		for _, p := range n.pods {
			if p.state != "已完成" && p.state != "失败" {
				running++
			}
		}
		rows = append(rows, []string{n.name, n.ip, strings.Join(n.roles, "、"), strings.Join(n.labels, "、"), n.state,
			strconv.Itoa(running), strconv.Itoa(n.tracked), strconv.Itoa(n.eligible)})
	}
	mdTable(&r.b, []string{"节点", "地址", "角色", "标签", "状态", "运行中的 Pod", "其中连库", "可以调度的连库组件"}, rows)
}

// workloads 写“连库组件、停止顺序和恢复顺序”一节。
func (r *report) workloads() {
	var rows [][]string
	position := func(order []string) map[string]int {
		at := map[string]int{}
		for i, resource := range order {
			at[resource] = i + 1
		}
		return at
	}
	stopAt, resumeAt := position(r.inv.stop), position(r.inv.resume)
	fmt.Fprintf(&r.b, "## 连库组件\n\n切换时停止和恢复的就是这些组件，共 %d 个。它们在启动时读取数据库地址和口令，所以改指向必须重启。\n\n", len(r.inv.stop))
	for _, resource := range r.inv.resume {
		w := r.inv.workloads[resource]
		scope := w.selector
		if scope == "" {
			scope = "没有限制"
		}
		if len(w.candidates) == 0 {
			scope += "：现在没有符合条件的节点"
		} else {
			scope += "：" + names(w.candidates)
		}
		rows = append(rows, []string{"`" + resource + "`", r.inv.replicas(w), strconv.Itoa(stopAt[resource]), strconv.Itoa(resumeAt[resource]),
			scope, where(w.pods), probes(w.obj)})
	}
	mdTable(&r.b, []string{"组件", "副本（就绪/期望）", "停止次序", "恢复次序", "可以调度到", "现在运行在", "探针"}, rows)
	if len(r.inv.unknown) > 0 {
		r.b.WriteString("本工具没有核对过停启位置的组件：`" + strings.Join(r.inv.unknown, "`、`") + "`。它们排在顺序的中间，确认位置之后，切换时加 `--accept-unknown`。\n\n")
	}
	r.b.WriteString("### 停止顺序\n\n定时任务最先暂停。然后先停入口和接入层，再停业务服务，最后停 wisteria 和备份。全部退出、旧连接断开之后才做停服后的核对。\n\n")
	for i, resource := range r.inv.stop {
		fmt.Fprintf(&r.b, "%d. `%s`：%s\n", i+1, resource, r.inv.action(resource, true))
	}
	r.b.WriteString("\n### 恢复顺序\n\n停服前已经人工暂停的组件保持原状。本轮停下的组件按下面的顺序恢复，全部拉起之后再统一等就绪。定时任务最后恢复。\n\n")
	for i, resource := range r.inv.resume {
		fmt.Fprintf(&r.b, "%d. `%s`：%s\n", i+1, resource, r.inv.action(resource, false))
	}
	r.b.WriteString("\n")
	if r.inv.workloads[Wisteria] != nil {
		r.b.WriteString("已经核实的启动依赖（产品 3.4.1.69）：`titan-wisteria` 启动时要调用 `titan-user-srv`，它的存活探针还要等 Web 的内部接口，" +
			"所以不能恢复一个、等一个。`titan-backup` 启动时读取 wisteria 生成的共享配置，排在最后。\n\n")
	}
}

// exposed 写“节点地址上直接开着的端口”一节。
func (r *report) exposed() {
	var rows [][]string
	r.b.WriteString("## 节点地址上直接开着的端口\n\n主机网络的 Pod 直接用节点的地址，集群外的 Agent 和浏览器访问的就是这些。端口取自容器声明和转发到它的服务。\n\n")
	type exposure struct {
		ips   map[string]bool
		ports map[int]bool
	}
	exposed, modes := map[string]*exposure{}, map[string]string{}
	for owner, pods := range r.inv.pods {
		for _, p := range pods {
			if p.node == nil || p.state == "已完成" || p.state == "失败" || (!p.hostNet && len(p.hostPorts) == 0) {
				continue
			}
			e := exposed[owner]
			if e == nil {
				e = &exposure{ips: map[string]bool{}, ports: map[int]bool{}}
				exposed[owner] = e
			}
			e.ips[p.node.ip] = true
			set, mode := p.ports, "主机网络"
			if !p.hostNet {
				set, mode = p.hostPorts, "主机端口"
			}
			modes[owner] = mode
			for port := range set {
				e.ports[port] = true
			}
		}
	}
	for _, owner := range r.inv.owners {
		e := exposed[owner]
		if e == nil {
			continue
		}
		var ips []string
		for ip := range e.ips {
			ips = append(ips, ip)
		}
		sort.Slice(ips, func(i, j int) bool { return ipLess(ips[i], ips[j]) })
		open := ports(e.ports)
		if open == "" {
			open = "没有声明"
		}
		connected := ""
		if w := r.inv.workloads[owner]; w != nil && w.tracked {
			connected = "是"
		}
		rows = append(rows, []string{"`" + owner + "`", modes[owner], strings.Join(ips, "、"), open, connected})
	}
	for _, s := range r.inv.services {
		var np []string
		for _, p := range list(s, "spec", "ports") {
			if n := num(p, 0, "nodePort"); n != 0 {
				np = append(np, fmt.Sprintf("%d（转到服务端口 %d）", n, num(p, 0, "port")))
			}
		}
		if len(np) > 0 {
			rows = append(rows, []string{"服务 `" + name(s) + "`", "节点端口", "全部节点", strings.Join(np, "、"), ""})
		}
	}
	mdTable(&r.b, []string{"组件", "方式", "节点地址", "端口", "连库"}, rows)
}

// podsByAddress 写“每个地址上的 Pod”一节。
func (r *report) podsByAddress() {
	var rows [][]string
	r.b.WriteString("## 每个地址上的 Pod\n\n")
	for _, n := range r.inv.nodes {
		fmt.Fprintf(&r.b, "### %s（%s）\n\n", n.ip, n.name)
		if len(n.pods) == 0 {
			r.b.WriteString("这个节点上没有本命名空间的 Pod。\n\n")
			continue
		}
		rows = nil
		for _, p := range n.pods {
			addr := p.ip
			if p.hostNet {
				addr = "主机网络"
			}
			connected := ""
			if p.tracked {
				connected = "是"
			}
			rows = append(rows, []string{"`" + p.owner + "`", p.name, addr, p.state, connected})
		}
		mdTable(&r.b, []string{"组件", "Pod", "Pod 地址", "状态", "连库"}, rows)
	}
	var homeless []string
	for _, pods := range r.inv.pods {
		for _, p := range pods {
			if p.node == nil {
				homeless = append(homeless, p.name+"（"+p.state+"）")
			}
		}
	}
	if len(homeless) > 0 {
		sort.Strings(homeless)
		r.b.WriteString("还没有分配节点的 Pod：" + strings.Join(homeless, "、") + "。\n\n")
	}
}

// others 写“不连库的组件”一节。
func (r *report) others() {
	var rows [][]string
	r.b.WriteString("## 不连库的组件\n\n切换时不动它们。\n\n")
	for _, owner := range r.inv.owners {
		w := r.inv.workloads[owner]
		if w != nil && w.tracked {
			continue
		}
		state := fmt.Sprintf("%d 个 Pod", len(r.inv.pods[owner]))
		if w != nil {
			state = r.inv.replicas(w)
		}
		rows = append(rows, []string{"`" + owner + "`", state, where(r.inv.pods[owner])})
	}
	mdTable(&r.b, []string{"组件", "副本（就绪/期望）", "现在运行在"}, rows)
}

// services 写“服务”一节。
func (r *report) services() {
	var rows [][]string
	r.b.WriteString("## 服务\n\n集群内部的访问地址。后端取自服务当前的端点。\n\n")
	for _, s := range r.inv.services {
		kindOf, addr := str(s, "spec", "type"), str(s, "spec", "clusterIP")
		if addr == "None" {
			kindOf, addr = "无头服务", ""
		}
		var sp []string
		for _, p := range list(s, "spec", "ports") {
			sp = append(sp, strconv.Itoa(num(p, 0, "port")))
		}
		count, missing := map[string]int{}, 0
		for _, subset := range list(r.inv.endpoints[name(s)], "subsets") {
			for _, a := range list(subset, "addresses") {
				owner := str(a, "targetRef", "name")
				for o, pods := range r.inv.pods {
					for _, p := range pods {
						if p.name == owner {
							owner = o
						}
					}
				}
				count[owner]++
			}
			missing += len(list(subset, "notReadyAddresses"))
		}
		var backends []string
		for owner, n := range count {
			backends = append(backends, fmt.Sprintf("%s×%d", owner, n))
		}
		sort.Strings(backends)
		if missing > 0 {
			backends = append(backends, fmt.Sprintf("另有 %d 个未就绪", missing))
		}
		if len(backends) == 0 {
			backends = []string{"现在没有后端"}
		}
		rows = append(rows, []string{name(s), kindOf, addr, strings.Join(sp, "、"), strings.Join(backends, "、")})
	}
	mdTable(&r.b, []string{"服务", "类型", "集群地址", "端口", "后端"}, rows)
}
