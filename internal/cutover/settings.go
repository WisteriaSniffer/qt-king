package cutover

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"qt-king/internal/qtcfg"
)

const (
	forward  = "forward"
	rollback = "rollback"
)

func snapshotMeta(dest string) (Obj, error) {
	var meta Obj
	if err := readJSON(filepath.Join(dest, "snapshot.json"), &meta); err != nil {
		return nil, fmt.Errorf("快照不完整：%w", err)
	}
	return meta, nil
}

func savedConfigMap(dest, cm string) (Obj, error) {
	var o Obj
	err := readJSON(filepath.Join(dest, "configmaps", cm+".json"), &o)
	return o, err
}

func savedValue(dest, cm string) (string, error) {
	o, err := savedConfigMap(dest, cm)
	if err != nil {
		return "", err
	}
	return str(o, "data", qtcfg.Files[cm]), nil
}

// texts 读取快照里某个子目录下的三份配置文件。
func texts(dest, sub string) (map[string]string, error) {
	out := map[string]string{}
	for cm, key := range qtcfg.Files {
		data, err := os.ReadFile(filepath.Join(dest, sub, key))
		if err != nil {
			return nil, err
		}
		out[cm] = string(data)
	}
	return out, nil
}

var dnsName = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?$`)

// endpoint 校验青藤连接企业版要用的地址，返回不带方括号的主机和 主机:端口。
func endpoint(dest, vip string, port int) (bare, hostPort string, err error) {
	bare = strings.Trim(vip, "[]")
	if ip := net.ParseIP(bare); ip == nil && !dnsName.MatchString(bare) {
		return "", "", errors.New("APP_HOST 请填写 IP 或 DNS 名称，端口用 APP_PORT 指定")
	}
	hostPort = net.JoinHostPort(bare, strconv.Itoa(port))
	original, err := savedValue(dest, "titan-java-config")
	if err != nil {
		return "", "", err
	}
	meta, err := snapshotMeta(dest)
	if err != nil {
		return "", "", err
	}
	oldPort, err := qtcfg.PropertyValue(original, "mysql.port")
	if err != nil {
		return "", "", err
	}
	isOld := false
	for _, h := range meta["oldHosts"].([]any) {
		if s, _ := h.(string); strings.EqualFold(s, bare) {
			isOld = true
		}
	}
	if port < 1 || port > 65535 || (isOld && strconv.Itoa(port) == oldPort) {
		return "", "", errors.New("APP_HOST 和 APP_PORT 指向的就是原来的 CE，请核对")
	}
	return bare, hostPort, nil
}

type field struct{ cm, key, value string }

func expectedProperties(dest, vip string, port int) (string, []field, error) {
	bare, hostPort, err := endpoint(dest, vip, port)
	if err != nil {
		return "", nil, err
	}
	p := strconv.Itoa(port)
	return hostPort, []field{
		{"titan-java-config", "mysql.ip", bare}, {"titan-java-config", "mysql.port", p}, {"titan-java-config", "mysql.clusterNodes", hostPort},
		{"titan-php-config", "db.web.ip", bare}, {"titan-php-config", "db.web.port", p},
		{"titan-php-config", "db.agent_monitor.ip", bare}, {"titan-php-config", "db.agent_monitor.port", p},
	}, nil
}

// validateNext 核对候选的三份配置确实指向指定的地址，返回它们的内容。
func validateNext(dest, vip string, port int, data map[string]string) (map[string]string, error) {
	hostPort, expected, err := expectedProperties(dest, vip, port)
	if err != nil {
		return nil, err
	}
	if data == nil {
		if data, err = texts(dest, "next"); err != nil {
			return nil, err
		}
	}
	original, err := savedValue(dest, "titan-java-config")
	if err != nil {
		return nil, err
	}
	cluster, err := qtcfg.PropertyValue(original, "mysql.cluster")
	if err != nil {
		return nil, err
	}
	checks := append([]field{{"titan-java-config", "mysql.type", "oceanbase"}, {"titan-java-config", "mysql.cluster", cluster}}, expected...)
	var failed []string
	for _, c := range checks {
		if got, err := qtcfg.PropertyValue(data[c.cm], c.key); err != nil || got != c.value {
			failed = append(failed, c.key)
		}
	}
	if got, err := qtcfg.PatrolEndpoint(data["patrol-config"]); err != nil || got != strings.ToLower(hostPort) {
		failed = append(failed, "application.mysqlConfig.addr")
	}
	if len(failed) > 0 {
		return nil, errors.New("候选配置里以下字段与指定的地址不一致：" + strings.Join(failed, "、"))
	}
	return data, nil
}

// Prepare 在快照的 next/ 下生成候选配置：只替换七个地址属性和巡检的端点，其余内容按原字节保留。
func Prepare(dest, vip string, port int) error {
	hostPort, expected, err := expectedProperties(dest, vip, port)
	if err != nil {
		return err
	}
	data, err := texts(dest, "next")
	if err != nil {
		return err
	}
	for _, f := range expected {
		original, err := savedValue(dest, f.cm)
		if err != nil {
			return err
		}
		old, err := qtcfg.PropertyValue(original, f.key)
		if err != nil {
			return err
		}
		current, err := qtcfg.PropertyValue(data[f.cm], f.key)
		if err != nil {
			return err
		}
		if current == f.value {
			continue
		}
		if current != old {
			return errors.New("next 里的这个字段已被改成第三个值：" + f.key)
		}
		pattern := regexp.MustCompile(`(?m)^([ \t]*` + regexp.QuoteMeta(f.key) + `[ \t]*[=:][ \t]*["']?)` + regexp.QuoteMeta(old) + `(["']?[ \t]*\r?)$`)
		if len(pattern.FindAllStringIndex(data[f.cm], -1)) != 1 {
			return errors.New("无法保留原属性的格式，请手工编辑：" + f.key)
		}
		data[f.cm] = pattern.ReplaceAllString(data[f.cm], "${1}"+strings.ReplaceAll(f.value, "$", "$$")+"${2}")
	}
	saved, err := savedValue(dest, "patrol-config")
	if err != nil {
		return err
	}
	index, addr, err := qtcfg.PatrolField(data["patrol-config"])
	if err != nil {
		return err
	}
	_, originalAddr, err := qtcfg.PatrolField(saved)
	if err != nil {
		return err
	}
	if addr == originalAddr {
		old, err := qtcfg.PatrolEndpoint(saved)
		if err != nil {
			return err
		}
		// 端点前后不能紧挨着其他地址字符，避免替换到更长地址的一部分。
		at := -1
		lower, boundary := strings.ToLower(addr), "abcdefghijklmnopqrstuvwxyz0123456789_.:[]-"
		for from := 0; ; {
			i := strings.Index(lower[from:], old)
			if i < 0 {
				break
			}
			i += from
			before := i == 0 || !strings.ContainsRune(boundary, rune(lower[i-1]))
			after := i+len(old) == len(lower) || !strings.ContainsRune(boundary, rune(lower[i+len(old)]))
			if before && after {
				if at >= 0 {
					return errors.New("巡检的原端点出现了不止一次，请核对快照里的地址")
				}
				at = i
			}
			from = i + 1
		}
		if at < 0 {
			return errors.New("无法定位巡检的原端点，请核对快照里的地址")
		}
		newAddr := addr[:at] + hostPort + addr[at+len(old):]
		lines := strings.SplitAfter(data["patrol-config"], "\n")
		lines[index] = strings.Replace(lines[index], originalAddr, newAddr, 1)
		data["patrol-config"] = strings.Join(lines, "")
	} else if got, err := qtcfg.PatrolEndpoint(data["patrol-config"]); err != nil || got != strings.ToLower(hostPort) {
		return errors.New("next 里的巡检地址已被改成第三个值")
	}
	if _, err := validateNext(dest, vip, port, data); err != nil {
		return err
	}
	for cm, key := range qtcfg.Files {
		path := filepath.Join(dest, "next", key)
		if current, _ := os.ReadFile(path); string(current) == data[cm] {
			continue
		}
		if err := writeFile(path, []byte(data[cm])); err != nil {
			return err
		}
	}
	return nil
}

var (
	topLevelKey  = regexp.MustCompile(`^[\w.-]+:`)
	usernameLine = regexp.MustCompile(`^(?:mysql_username|'mysql_username'|"mysql_username")\s*:`)
	usernameForm = regexp.MustCompile(`^(.*?:[ \t]*)(['"]?)([A-Za-z0-9_.@#$%+-]*)(['"]?)([ \t]*(?:[ \t]#.*)?)$`)
	loginForm    = regexp.MustCompile(`^[A-Za-z0-9_.$%+-]+@[A-Za-z0-9_.-]+(?:#[A-Za-z0-9_.-]+)?$`)
)

const defaultLogin = "root@qt" // 产品在没有写 mysql_username 时使用的登录名

// loginEnv 读取或改写 titan-env.yml 顶层的 mysql_username，其他内容按原字节保留。
// wanted 为空时返回当前登录名，否则返回改写后的全文。
func loginEnv(text, wanted string) (string, error) {
	lines := strings.SplitAfter(text, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	top, firstContent := false, -1
	var indices []int
	for i, line := range lines {
		if topLevelKey.MatchString(line) {
			top = true
		}
		if firstContent < 0 && strings.TrimSpace(line) != "" && !strings.HasPrefix(strings.TrimSpace(line), "#") {
			firstContent = i
		}
		if usernameLine.MatchString(line) {
			indices = append(indices, i)
		}
	}
	if !top {
		return "", errors.New("无法识别 titan-env.yml 的顶层映射")
	}
	for i, line := range lines {
		if strings.TrimSpace(line) == "---" && i != firstContent {
			return "", errors.New("titan-env.yml 是多文档格式，需要由产品的发布源处理")
		}
	}
	if len(indices) > 1 {
		return "", errors.New("titan-env 里的 mysql_username 重复")
	}
	current := ""
	var m []string
	var old string
	if len(indices) == 1 {
		old = strings.TrimRight(lines[indices[0]], "\r\n")
		m = usernameForm.FindStringSubmatch(old)
		if m == nil || m[2] != m[4] {
			return "", errors.New("mysql_username 的写法无法识别")
		}
		current = m[3]
	}
	if current == "" {
		current = defaultLogin
	}
	if wanted == "" {
		return current, nil
	}
	if !loginForm.MatchString(wanted) {
		return "", errors.New("登录名须为 用户@租户 或 用户@租户#集群")
	}
	if wanted == current {
		return text, nil
	}
	quoted, _ := json.Marshal(wanted)
	if len(indices) == 1 {
		i := indices[0]
		lines[i] = m[1] + string(quoted) + m[5] + lines[i][len(old):]
		return strings.Join(lines, ""), nil
	}
	ending := "\n"
	if strings.Contains(text, "\r\n") {
		ending = "\r\n"
	}
	pos := len(lines)
	for i, line := range lines {
		if strings.TrimSpace(line) == "..." {
			pos = i
			break
		}
	}
	prefix := ""
	if pos > 0 && !strings.HasSuffix(lines[pos-1], "\n") {
		prefix = ending
	}
	inserted := prefix + "mysql_username: " + string(quoted) + ending
	lines = append(lines[:pos], append([]string{inserted}, lines[pos:]...)...)
	return strings.Join(lines, ""), nil
}

type authValue struct {
	UID   string `json:"uid"`
	Value string `json:"value"`
}

func authBefore(dest string) (map[string]authValue, error) {
	before := map[string]authValue{}
	err := readJSON(filepath.Join(dest, "auth-before.json"), &before)
	return before, err
}

// PrepareAuth 准备候选的登录名和产品密文。发布版本锁定之后不能再换。
func PrepareAuth(dest, login, cipher string) error {
	if _, err := os.Stat(filepath.Join(dest, "release.json")); err == nil {
		return errors.New("这个快照已经锁定了发布版本，凭据不能中途更换；新的切换请重新取快照")
	}
	if err := validateCipher(cipher); err != nil {
		return err
	}
	before, err := authBefore(dest)
	if err != nil {
		return err
	}
	env, err := loginEnv(before[EnvCM].Value, login)
	if err != nil {
		return err
	}
	return writeJSON(filepath.Join(dest, "auth-next.json"), map[string]string{DBSecret: cipher, EnvCM: env})
}

// stagedAuth 读取候选的登录名和密文，并确认 titan-env 的候选除登录名之外没有别的改动。
func stagedAuth(dest string) (map[string]string, error) {
	values := map[string]string{}
	if err := readJSON(filepath.Join(dest, "auth-next.json"), &values); err != nil {
		return nil, errors.New("快照里还没有候选的登录名和密文")
	}
	if len(values) != 2 || values[DBSecret] == "" || values[EnvCM] == "" {
		return nil, errors.New("候选的账号与密文不完整")
	}
	if err := validateCipher(values[DBSecret]); err != nil {
		return nil, err
	}
	before, err := authBefore(dest)
	if err != nil {
		return nil, err
	}
	login, err := loginEnv(values[EnvCM], "")
	if err != nil {
		return nil, err
	}
	if rebuilt, err := loginEnv(before[EnvCM].Value, login); err != nil || rebuilt != values[EnvCM] {
		return nil, errors.New("titan-env 的候选里有登录名以外的差异")
	}
	return values, nil
}

// directionConfig 返回某个方向上五个对象应有的值：rollback 是快照里的原值，forward 是本次锁定的发布版本。
func directionConfig(dest, direction string) (map[string]string, error) {
	if direction == forward {
		values := map[string]string{}
		if err := readJSON(filepath.Join(dest, "release.json"), &values); err != nil {
			return nil, errors.New("缺少本次的发布记录 release.json")
		}
		return values, nil
	}
	values := map[string]string{}
	for cm := range qtcfg.Files {
		v, err := savedValue(dest, cm)
		if err != nil {
			return nil, err
		}
		values[cm] = v
	}
	before, err := authBefore(dest)
	if err != nil {
		return nil, err
	}
	for k, v := range before {
		values[k] = v.Value
	}
	return values, nil
}

func released(dest string) bool {
	_, err := os.Stat(filepath.Join(dest, "release.json"))
	return err == nil
}

// requireCE 要求三份配置全部指向给定的 CE 业务地址。
func requireCE(data map[string]string, ceEndpoint string) error {
	e, err := qtcfg.Read(data)
	if err != nil {
		return err
	}
	if !e.PointsAt(ceEndpoint) {
		return fmt.Errorf("三份配置没有全部指向 CE 的业务地址 %s，不能作为 CE 的基线", ceEndpoint)
	}
	return nil
}
