package cutover

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"qt-king/internal/config"
	"qt-king/internal/qtcfg"
)

func table(path string, columns []string, rows [][]string) error {
	sort.Slice(rows, func(i, j int) bool { return strings.Join(rows[i], "\t") < strings.Join(rows[j], "\t") })
	var b strings.Builder
	b.WriteString(strings.Join(columns, "\t") + "\n")
	for _, r := range rows {
		b.WriteString(strings.Join(r, "\t") + "\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

// Snapshot 在 dest 建立切换用的快照：五个配置对象的原值、全部相关对象的清单，以及供人核对的几张表。
// 只在三份配置全部指向 CE 时才能取，它是切回的依据。dest 必须还不存在。
func Snapshot(ctx context.Context, cl *Cluster, dest, ceEndpoint string) error {
	if _, err := os.Stat(dest); err == nil {
		return errors.New("快照目录已存在，请换一个名字")
	}
	nsUID, err := cl.UID(ctx)
	if err != nil {
		return err
	}
	configs, err := cl.Items(ctx, "configmaps")
	if err != nil {
		return err
	}
	objects, err := cl.Items(ctx, group)
	if err != nil {
		return err
	}
	nodes, err := cl.Items(ctx, "nodes")
	if err != nil {
		return err
	}
	current := map[string]Obj{}
	var env Obj
	for _, o := range configs {
		if _, ok := qtcfg.Files[name(o)]; ok {
			current[name(o)] = o
		}
		if name(o) == EnvCM {
			env = o
		}
	}
	source := map[string]string{}
	for cm, key := range qtcfg.Files {
		if !has(current[cm], "data", key) {
			return fmt.Errorf("集群里缺少配置 %s/%s", cm, key)
		}
		source[cm] = str(current[cm], "data", key)
	}
	if err := requireCE(source, ceEndpoint); err != nil {
		return err
	}
	if env == nil || !has(env, "data", authKeys[EnvCM]) {
		return errors.New("集群里缺少业务账号所在的 titan-env.yml")
	}
	secret, err := cl.DBCipher(ctx)
	if err != nil {
		return err
	}
	host, err := qtcfg.PropertyValue(source["titan-java-config"], "mysql.ip")
	if err != nil {
		return err
	}
	oldHosts := map[string]bool{host: true}
	for _, o := range objects {
		if ref(o) == "service/"+strings.Split(host, ".")[0] {
			if ip := str(o, "spec", "clusterIP"); ip != "" && ip != "None" {
				oldHosts[ip] = true
			}
		}
	}
	mentions := func(text string) bool {
		for h := range oldHosts {
			if strings.Contains(text, h) {
				return true
			}
		}
		return false
	}

	webDBs, err := webBaseline(ctx, cl, source, str(env, "data", authKeys[EnvCM]), str(secret, "data", authKeys[DBSecret]))
	if err != nil {
		return err
	}

	if err := os.Mkdir(dest, 0o700); err != nil {
		return err
	}
	for _, sub := range []string{"original", "next", "configmaps"} {
		if err := os.Mkdir(filepath.Join(dest, sub), 0o700); err != nil {
			return err
		}
	}
	for cm, key := range qtcfg.Files {
		if err := writeJSON(filepath.Join(dest, "configmaps", cm+".json"), current[cm]); err != nil {
			return err
		}
		for _, sub := range []string{"original", "next"} {
			if err := os.WriteFile(filepath.Join(dest, sub, key), []byte(source[cm]), 0o600); err != nil {
				return err
			}
		}
	}
	before := map[string]authValue{
		DBSecret: {UID: uid(secret), Value: str(secret, "data", authKeys[DBSecret])},
		EnvCM:    {UID: uid(env), Value: str(env, "data", authKeys[EnvCM])},
	}
	if err := writeJSON(filepath.Join(dest, "auth-before.json"), before); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(dest, "objects.json"), objects); err != nil {
		return err
	}

	var nodeRows, cmRows, workloads, credentials [][]string
	for _, n := range nodes {
		var ips []string
		for _, a := range list(n, "status", "addresses") {
			if str(a, "type") == "InternalIP" {
				ips = append(ips, str(a, "address"))
			}
		}
		nodeRows = append(nodeRows, []string{name(n), strings.Join(ips, ",")})
	}
	for _, o := range configs {
		for key, val := range dict(o, "data") {
			if s, _ := val.(string); mentions(s) {
				cmRows = append(cmRows, []string{name(o), key})
			}
		}
	}
	for _, o := range objects {
		if !appKinds[kind(o)] {
			continue
		}
		maps, secrets := references(o)
		for secret := range secrets {
			credentials = append(credentials, []string{ref(o), secret})
		}
		var relevant []string
		for cm := range qtcfg.Files {
			if maps[cm] {
				relevant = append(relevant, cm)
			}
		}
		sort.Strings(relevant)
		spec, _ := json.Marshal(podSpec(o))
		literal := mentions(string(spec))
		indirect := ""
		if backupConsumer(o) {
			indirect = sharedJSON
		}
		if len(relevant) == 0 && !literal && indirect == "" && ref(o) != Backup {
			continue
		}
		state := str(o, "status", "phase")
		switch kind(o) {
		case "Deployment", "StatefulSet":
			state = fmt.Sprint(num(o, 1, "spec", "replicas"))
		case "CronJob":
			state = fmt.Sprintf("suspend=%v", flag(o, "spec", "suspend"))
		}
		workloads = append(workloads, []string{ref(o), state, strings.Join(relevant, ","), fmt.Sprint(literal), indirect})
	}
	for file, t := range map[string]struct {
		columns []string
		rows    [][]string
	}{
		"nodes.tsv":             {[]string{"node", "InternalIP"}, nodeRows},
		"workloads.tsv":         {[]string{"resource", "original_state", "active_config_refs", "literal_old_host", "indirect_config_file"}, workloads},
		"other-config-refs.tsv": {[]string{"configmap", "key"}, cmRows},
		"secret-refs.tsv":       {[]string{"resource", "referenced_secret_name"}, credentials},
	} {
		if err := table(filepath.Join(dest, file), t.columns, t.rows); err != nil {
			return err
		}
	}
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return err
	}
	hosts := make([]string, 0, len(oldHosts))
	for h := range oldHosts {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	// 写在最后。没有它的目录是未完成的快照，后面的步骤不接受。
	return writeJSON(filepath.Join(dest, "snapshot.json"), Obj{"format": 1, "namespace": cl.Namespace, "namespaceUID": nsUID,
		"changeId": hex.EncodeToString(id), "oldHosts": hosts, "webDatabases": webDBs})
}

// Open 核对快照属于当前连着的这个集群。
func Open(ctx context.Context, cl *Cluster, dest string) (Obj, error) {
	meta, err := snapshotMeta(dest)
	if err != nil {
		return nil, err
	}
	if num(meta, 0, "format") != 1 || str(meta, "namespace") != cl.Namespace {
		return nil, errors.New("快照的格式或命名空间与当前环境不符")
	}
	live, err := cl.UID(ctx)
	if err != nil {
		return nil, err
	}
	if live != str(meta, "namespaceUID") {
		return nil, errors.New("命名空间的 UID 与快照不同，请核对连的是不是同一个集群")
	}
	return meta, nil
}

// 在部署容器里用产品自带的函数加密，并回解校验。口令和加密配置都从标准输入传入。
const makeCipher = `
import base64, contextlib, os, sys
password = sys.stdin.readline().rstrip("\n")
try:
    config = base64.b64decode(sys.stdin.read().strip(), validate=True).decode("utf-8")
    if not config:
        raise ValueError()
    sys.path.insert(0, "/data/filter_plugins")
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
        from titan_utils import encrypt_string, decrypt_string
        def text(value):
            return value.decode("utf-8") if isinstance(value, bytes) else value
        cipher = text(encrypt_string(password, config))
        if not cipher or cipher == password or text(decrypt_string(cipher, config)) != password:
            raise ValueError()
    print(base64.b64encode(cipher.encode("utf-8")).decode("ascii"))
except Exception:
    sys.exit("failed")
`

var deployExec = []string{"exec", "-i", "titan-deploy-0", "-c", "titan-deploy", "--", "python3", "-B", "-c"}

func (c *Cluster) pbeConfig(ctx context.Context) (string, error) {
	return c.K(ctx, nil, "get", "secret/"+DBSecret, "-o", "jsonpath={.data.pbeconfig}")
}

// MakeCipher 把明文口令加密成本环境青藤可用的产品密文。密文与每个环境的加密配置绑定，不能跨环境使用。
func MakeCipher(ctx context.Context, cl *Cluster, password string) (string, error) {
	if !config.AppPasswordRule.MatchString(password) {
		return "", errors.New("应用口令须为 8–64 位，只含字母、数字和 ! @ # _ . -")
	}
	config, err := cl.pbeConfig(ctx)
	if err != nil {
		return "", err
	}
	out, err := cl.K(ctx, []byte(password+"\n"+config), append(deployExec, makeCipher)...)
	if err != nil {
		return "", errors.New("产品密文生成或回解校验失败，请核对部署版本及加密配置")
	}
	cipher := strings.TrimSpace(out)
	if err := validateCipher(cipher); err != nil {
		return "", errors.New("部署容器没有返回预期格式的密文")
	}
	return cipher, nil
}

// 只比较待发布的密文与给定的口令，部署容器只返回是否匹配。
const checkCipher = `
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
`

// CipherMatches 确认密文解出来就是给定的口令。
func CipherMatches(ctx context.Context, cl *Cluster, password, cipher string) error {
	config, err := cl.pbeConfig(ctx)
	if err != nil {
		return err
	}
	payload, _ := json.Marshal([]string{password, cipher, config})
	out, err := cl.K(ctx, payload, append(deployExec, checkCipher)...)
	if err != nil || strings.TrimSpace(out) != "ok" {
		return errors.New("应用口令与待发布的产品密文不一致")
	}
	return nil
}
