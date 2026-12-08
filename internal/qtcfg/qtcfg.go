// Package qtcfg 读出青藤三份配置里的数据库地址，用来判断青藤现在指向哪一端。
package qtcfg

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// 三个 ConfigMap 及其中存放数据库地址的文件。
var Files = map[string]string{
	"titan-java-config": "java.properties",
	"titan-php-config":  "build.properties",
	"patrol-config":     "settings.yml",
}

// PropertyValue 取 properties 文件里唯一的一行 key=value。找不到或出现多次都算错误。
func PropertyValue(data, key string) (string, error) {
	pattern := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(key) + `[ \t]*[=:][ \t]*([^\r\n]*)$`)
	found := pattern.FindAllStringSubmatch(strings.ReplaceAll(data, "\r\n", "\n"), -1)
	if len(found) != 1 {
		return "", fmt.Errorf("属性 %s 出现了 %d 次，应当恰好一次", key, len(found))
	}
	return strings.Trim(strings.TrimSpace(found[0][1]), `"'`), nil
}

var yamlLine = regexp.MustCompile(`^( *)([\w.-]+):(?: +(.*)|\s*)$`)

// PatrolField 取 settings.yml 里 application.mysqlConfig.addr 所在的行号和值。只识别现场使用的嵌套标量写法。
func PatrolField(data string) (int, string, error) {
	type parent struct {
		depth int
		key   string
	}
	type hit struct {
		index int
		value string
	}
	var stack []parent
	var hits []hit
	for index, line := range strings.Split(data, "\n") {
		m := yamlLine.FindStringSubmatch(strings.TrimRight(line, "\r"))
		if m == nil {
			continue
		}
		depth, key, value := len(m[1]), m[2], strings.TrimSpace(m[3])
		for len(stack) > 0 && stack[len(stack)-1].depth >= depth {
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 2 && stack[0].key == "application" && stack[1].key == "mysqlConfig" && key == "addr" {
			addr := value
			if i := comment.FindStringIndex(addr); i != nil {
				addr = addr[:i[0]]
			}
			hits = append(hits, hit{index, strings.Trim(strings.TrimSpace(addr), `"'`)})
		}
		if value == "" || strings.HasPrefix(value, "#") {
			stack = append(stack, parent{depth, key})
		}
	}
	if len(hits) != 1 {
		return 0, "", fmt.Errorf("settings.yml 里的 application.mysqlConfig.addr 出现了 %d 次，应当恰好一次", len(hits))
	}
	return hits[0].index, hits[0].value, nil
}

var comment = regexp.MustCompile(`\s+#`)

// PatrolAddr 取 settings.yml 里 application.mysqlConfig.addr 的值。
func PatrolAddr(data string) (string, error) {
	_, addr, err := PatrolField(data)
	return addr, err
}

var goDSN = regexp.MustCompile(`^(?:[^/]*@)?tcp\(([^()]+)\)(?:/.*)?$`)

// PatrolEndpoint 把巡检的地址归一成 主机:端口。地址可能是纯地址、带协议的 URL 或 Go 的 MySQL 连接串。
func PatrolEndpoint(data string) (string, error) {
	addr, err := PatrolAddr(data)
	if err != nil {
		return "", err
	}
	if m := goDSN.FindStringSubmatch(addr); m != nil {
		addr = m[1]
	}
	if !strings.Contains(addr, "://") {
		addr = "//" + addr
	}
	u, err := url.Parse(addr)
	if err != nil || u.Hostname() == "" || u.Port() == "" {
		return "", fmt.Errorf("无法从巡检配置里识别出单个主机和端口")
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return host + ":" + u.Port(), nil
}

// Endpoints 是三份配置里出现的数据库地址，都归一成 主机:端口。
type Endpoints struct {
	Java   []string // mysql.ip:mysql.port 和 mysql.clusterNodes
	Web    []string // db.web 和 db.agent_monitor
	Patrol string
}

// Read 从三份配置文件的内容里读出地址。configs 的键是 ConfigMap 名。
func Read(configs map[string]string) (Endpoints, error) {
	var e Endpoints
	get := func(cm, key string) (string, error) { return PropertyValue(configs[cm], key) }
	ip, err := get("titan-java-config", "mysql.ip")
	if err != nil {
		return e, err
	}
	port, err := get("titan-java-config", "mysql.port")
	if err != nil {
		return e, err
	}
	nodes, err := get("titan-java-config", "mysql.clusterNodes")
	if err != nil {
		return e, err
	}
	e.Java = []string{ip + ":" + port, nodes}
	for _, prefix := range []string{"db.web.", "db.agent_monitor."} {
		ip, err := get("titan-php-config", prefix+"ip")
		if err != nil {
			return e, err
		}
		port, err := get("titan-php-config", prefix+"port")
		if err != nil {
			return e, err
		}
		e.Web = append(e.Web, ip+":"+port)
	}
	e.Patrol, err = PatrolEndpoint(configs["patrol-config"])
	return e, err
}

// All 列出全部地址，用于提示。
func (e Endpoints) All() []string {
	return append(append(append([]string{}, e.Java...), e.Web...), e.Patrol)
}

// PointsAt 报告三份配置是否全部指向给定的 主机:端口。
func (e Endpoints) PointsAt(endpoint string) bool {
	for _, got := range e.All() {
		if !strings.EqualFold(got, endpoint) {
			return false
		}
	}
	return len(e.All()) == 5
}
