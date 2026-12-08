package cutover

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"qt-king/internal/config"
	"qt-king/internal/kube"
)

const ceClientSecret = "qt-king-ce-client"
const ceClientFile = "/etc/mysql/mysql_passwd_plain"
const pairTemplate = `go-template={{index .data "mysql_passwd"}}{{"\n"}}{{index .data "pbeconfig"}}`

// 只读取两个相关键。一次 GET 取得一致的密文和加密配置。
func credentialPair(ctx context.Context, cl *Cluster, secret string) ([]string, error) {
	out, err := cl.K(ctx, nil, "get", "secret/"+secret, "--ignore-not-found", "-o", pairTemplate)
	if err != nil || out == "" {
		return nil, err
	}
	pair := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(pair) != 2 || validateCipher(pair[0]) != nil || validateCipher(pair[1]) != nil {
		return nil, fmt.Errorf("Secret %s 的数据库密文或加密配置无效", secret)
	}
	return pair, nil
}

// 支持产品使用的 sh -c 初始化程序。遇到不同的挂载或入口，保留原模板并要求在发布源配置。
func clientPatch(st Obj) ([]Obj, error) {
	spec := podSpec(st)
	var ops []Obj
	source, volume := "", ""
	for i, v := range list(spec, "volumes") {
		name := str(v, "secret", "secretName")
		if name != DBSecret && name != ceClientSecret {
			continue
		}
		if source != "" {
			return nil, errors.New("CE 管理客户端有多个凭据卷，请核对发布源")
		}
		source, volume = name, name2(v)
		for _, item := range list(v, "secret", "items") {
			if k := str(item, "key"); k != "mysql_passwd" && k != "pbeconfig" {
				return nil, errors.New("CE 管理客户端的凭据卷还需要其他键，请在产品发布源拆分")
			}
		}
		if name == DBSecret {
			ops = append(ops, Obj{"op": "replace", "path": fmt.Sprintf("/spec/template/spec/volumes/%d/secret/secretName", i), "value": ceClientSecret})
		}
	}
	if source == "" {
		return nil, errors.New("无法识别 CE 管理客户端的数据库凭据卷，请核对发布源")
	}
	found := false
	for i, c := range list(spec, "initContainers") {
		var cmd []string
		putPath := ""
		for _, field := range []string{"command", "args"} {
			if a, ok := c[field].([]any); ok {
				for j, item := range a {
					v, ok := item.(string)
					if !ok {
						return nil, errors.New("初始化命令不是字符串")
					}
					cmd = append(cmd, v)
					if len(cmd) == 3 {
						putPath = fmt.Sprintf("/spec/template/spec/initContainers/%d/%s/%d", i, field, j)
					}
				}
			}
		}
		if !strings.Contains(strings.Join(cmd, " "), ceClientFile) {
			continue
		}
		if found || len(cmd) != 3 || (path.Base(cmd[0]) != "sh" && path.Base(cmd[0]) != "bash") || !strings.HasPrefix(cmd[1], "-") || !strings.Contains(cmd[1], "c") {
			return nil, errors.New("无法安全识别 CE 客户端的初始化 shell，请在产品发布源隔离凭据")
		}
		mounted := false
		for _, m := range list(c, "volumeMounts") {
			if name2(m) == volume {
				mounted = true
			}
		}
		if !mounted || !strings.Contains(cmd[2], "mysql_passwd") {
			return nil, errors.New("CE 初始化容器没有使用预期的密文卷")
		}
		found = true
		const end = "\n) && chmod 0600 " + ceClientFile
		if !strings.HasPrefix(cmd[2], "umask 077\n(\n") || !strings.HasSuffix(cmd[2], end) {
			ops = append(ops, Obj{"op": "replace", "path": putPath, "value": "umask 077\n(\n" + cmd[2] + end})
		}
	}
	if !found {
		return nil, errors.New("无法定位 CE 管理客户端解密程序")
	}
	return ops, nil
}

// IsolateClient 只在 CE 承载业务时，由操作者单独执行。创建后不覆盖已有 Secret。
const compareClientPassword = `IFS= read -r expected && actual=$(cat /etc/mysql/mysql_passwd_plain) && [ "$actual" = "$expected" ]`

func IsolateClient(ctx context.Context, cl *Cluster, cfg *config.Config, execute bool) error {
	ceEndpoint, home := cfg.CEEndpoint, cfg.Home
	endpoints, err := kube.Endpoints(ctx, cl.R)
	if err != nil {
		return err
	}
	if !endpoints.PointsAt(ceEndpoint) {
		return errors.New("只能在三份业务配置均指向 CE 时准备管理客户端")
	}
	st, err := cl.Get(ctx, "statefulset/obclient")
	if err != nil {
		return err
	}
	ops, err := clientPatch(st)
	if err != nil {
		return err
	}
	shared, err := credentialPair(ctx, cl, DBSecret)
	if err != nil {
		return err
	}
	if shared == nil {
		return errors.New("CE 活动凭据不存在")
	}
	password := cfg.CEAppPassword
	if password == "" {
		password = cfg.CE.Password
	}
	if err := CipherMatches(ctx, cl, password, shared[0]); err != nil {
		return err
	}
	items, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	pods, err := readyPods(items, st)
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return errors.New("须有就绪的 CE 管理客户端可核对原凭据")
	}
	for _, pod := range pods {
		if _, err := cl.K(ctx, []byte(password+"\n"), "exec", "-i", name(pod), "-c", "obclient", "--", "sh", "-c", compareClientPassword); err != nil {
			return errors.New("共享 Secret 解密后与就绪 CE 客户端正在使用的口令不同，停止准备")
		}
	}

	private, err := credentialPair(ctx, cl, ceClientSecret)
	if err != nil {
		return err
	}
	if private != nil && (private[0] != shared[0] || private[1] != shared[1]) {
		return errors.New("已有 CE 专用 Secret 与活动凭据不同，请核对口令轮换")
	}
	if !execute {
		return nil
	}
	if len(ops) > 0 {
		if uid(st) == "" || str(st, "metadata", "resourceVersion") == "" {
			return errors.New("客户端模板缺少 UID 或版本")
		}
		dir := filepath.Join(home, "state", "ce-client")
		if err = os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		if err = writeJSON(filepath.Join(dir, uid(st)+"-"+str(st, "metadata", "resourceVersion")+".json"), st); err != nil {
			return err
		}
	}
	if private == nil {
		b, _ := json.Marshal(Obj{"apiVersion": "v1", "kind": "Secret", "metadata": Obj{"name": ceClientSecret, "namespace": cl.Namespace}, "type": "Opaque", "data": Obj{"mysql_passwd": shared[0], "pbeconfig": shared[1]}})
		if _, err = cl.K(ctx, b, "create", "-f", "-"); err != nil {
			return errors.New("创建 CE 专用 Secret 失败，请核对权限和已有对象后重试")
		}
	}
	if len(ops) != 0 {
		active, err := credentialPair(ctx, cl, DBSecret)
		if err != nil || len(active) != 2 || active[0] != shared[0] || active[1] != shared[1] {
			return errors.New("共享凭据在准备期间发生变化，请核对后重试")
		}
		return cl.Patch(ctx, st, append([]Obj{{"op": "test", "path": "/metadata/uid", "value": uid(st)}}, ops...), home)
	}
	return nil
}

// checkCEClient 看固定登录本地 CE 的管理客户端用的是哪一份凭据。
// 共享口令将发生变化时，回切用的每个 CE 出口都必须能独立于这个客户端工作。
func (s *Switch) checkCEClient(ctx context.Context, originalCipher string) (shared bool, err error) {
	cl := s.Cl
	items, err := cl.Items(ctx, runtimeGroup)
	if err != nil {
		return false, err
	}
	for _, o := range items {
		if ref(o) != "statefulset/obclient" {
			continue
		}
		_, refs := references(o)
		if !refs[ceClientSecret] {
			cePassword := cmp.Or(s.Cfg.CEAppPassword, s.Cfg.CE.Password)
			if refs[DBSecret] && cePassword != s.Cfg.AppPassword {
				probes := map[string]bool{ref(o): true}
				for _, pod := range items {
					if kind(pod) == "Pod" && controllerUID(pod) == uid(o) {
						probes[name(pod)] = true
					}
				}
				for _, exit := range s.exits("CE") {
					i := strings.LastIndexByte(exit, '/')
					if i >= 0 && probes[exit[:i]] {
						return false, fmt.Errorf("CE 回切出口 %s 依赖共享口令的 obclient，企业版期间重建可能导致回切失败。请用 CE_PROBE_CONTAINERS 配齐独立的实际 CE 业务出口，或先完成 switch isolate-client", exit)
					}
				}
			}
			return refs[DBSecret], nil
		}
		if refs[DBSecret] {
			return false, errors.New("CE 管理客户端同时引用了共享凭据和专用凭据，隔离只做了一半；重新执行 switch isolate-client 并完成滚动验收")
		}
		if err := isolatedClient(ctx, cl, items, o, originalCipher); err != nil {
			return false, err
		}
	}
	return false, nil
}

func isolatedClient(ctx context.Context, cl *Cluster, items []Obj, o Obj, originalCipher string) error {
	pending, err := clientPatch(o)
	if err != nil || len(pending) > 0 {
		return errors.New("CE 管理客户端的初始化模板尚未固定专用凭据及明文权限")
	}
	pair, err := credentialPair(ctx, cl, ceClientSecret)
	if err != nil {
		return err
	}
	key, err := cl.pbeConfig(ctx)
	if err != nil {
		return err
	}
	if pair == nil || pair[0] != originalCipher || pair[1] != key {
		return errors.New("CE 管理客户端专用凭据与原 CE 密文或当前加密配置不符")
	}
	pods, err := readyPods(items, o)
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return errors.New("没有就绪的 CE 管理客户端可验证")
	}
	for _, pod := range pods {
		_, refs := references(pod)
		if refs[DBSecret] || !refs[ceClientSecret] {
			return errors.New("CE 管理客户端旧 Pod 尚未完成滚动")
		}
		out, err := cl.K(ctx, nil, "exec", name(pod), "-c", "obclient", "--", "stat", "-c", "%a", ceClientFile)
		if err != nil || strings.TrimSpace(out) != "600" {
			return errors.New("CE 管理客户端明文文件须为 0600 并可由探针读取")
		}
	}
	return nil
}

// sharedClientNotice 是客户端仍在用共享凭据时，切出前给操作人的提示。
const sharedClientNotice = "注意：CE 管理客户端 obclient 仍在使用共享凭据。两端口令不同时，企业版期间它如果重建，它的探针和 titank8s kdb oceanbase 会登不上 CE。切回后可按提示重建；也可在切出前执行 switch isolate-client"

// clientHint 在切回完成后查看仍用共享凭据的管理客户端。它在企业版期间重启过的话，
// 容器里留着的是企业版口令，需要重建一次才会重新解出 CE 口令。只提示，不改集群。
func (s *Switch) clientHint(ctx context.Context) {
	items, err := s.Cl.Items(ctx, runtimeGroup)
	if err != nil {
		return
	}
	for _, o := range items {
		if ref(o) != "statefulset/obclient" {
			continue
		}
		if _, refs := references(o); !refs[DBSecret] || refs[ceClientSecret] {
			return
		}
		for _, pod := range items {
			if kind(pod) != "Pod" || controllerUID(pod) != uid(o) {
				continue
			}
			ready := false
			for _, c := range list(pod, "status", "conditions") {
				ready = ready || (str(c, "type") == "Ready" && str(c, "status") == "True")
			}
			if !ready {
				s.Logf("注意：%s 没有就绪。它用的是共享凭据，多半在企业版期间重启过，容器里还留着企业版口令。执行 kubectl -n %s delete pod %s 让它按恢复后的凭据重建", ref(pod), s.Cl.Namespace, name(pod))
			}
		}
	}
}
