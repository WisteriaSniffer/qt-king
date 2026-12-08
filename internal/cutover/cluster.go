package cutover

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"qt-king/internal/kube"
)

// Cluster 是对一个命名空间的访问。
type Cluster struct {
	R         kube.Runner
	Namespace string
}

// K 执行一条 kubectl 命令，返回标准输出。
func (c *Cluster) K(ctx context.Context, stdin []byte, args ...string) (string, error) {
	out, err := c.R.Run(ctx, stdin, args...)
	return string(out), err
}

// Get 读取一个对象或一组对象。
func (c *Cluster) Get(ctx context.Context, resource string) (Obj, error) {
	out, err := c.R.Run(ctx, nil, "get", resource, "-o", "json")
	if err != nil {
		return nil, err
	}
	var o Obj
	if err := json.Unmarshal(out, &o); err != nil {
		return nil, fmt.Errorf("%s 的内容无法解析", resource)
	}
	return o, nil
}

// Items 读取一组对象的清单。
func (c *Cluster) Items(ctx context.Context, resource string) ([]Obj, error) {
	o, err := c.Get(ctx, resource)
	if err != nil {
		return nil, err
	}
	return list(o, "items"), nil
}

// UID 返回命名空间的 UID，用来确认连的还是取快照时的那个集群。
func (c *Cluster) UID(ctx context.Context) (string, error) {
	o, err := c.Get(ctx, "namespace/"+c.Namespace)
	if err == nil && uid(o) == "" {
		return "", errors.New("集群未返回命名空间的 UID")
	}
	return uid(o), err
}

// validateCipher 要求值是规范的非空 Base64，也就是 Secret 里 data 字段的格式。
func validateCipher(value string) error {
	raw, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(raw) == 0 || base64.StdEncoding.EncodeToString(raw) != value {
		return errors.New("数据库密文键为空，或不是规范的 Base64")
	}
	return nil
}

const cipherTemplate = `go-template={{.metadata.uid}}{{"\n"}}{{.metadata.resourceVersion}}{{"\n"}}{{if .immutable}}true{{else}}false{{end}}{{"\n"}}{{index .data "mysql_passwd"}}`

// DBCipher 只读取共享 Secret 里业务数据库密文这一个键，不导出其他值。
func (c *Cluster) DBCipher(ctx context.Context) (Obj, error) {
	out, err := c.K(ctx, nil, "get", "secret/"+DBSecret, "-o", cipherTemplate)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[3] == "" {
		return nil, errors.New("共享 Secret 缺少预期的数据库密文键或元数据")
	}
	if err := validateCipher(parts[3]); err != nil {
		return nil, err
	}
	return Obj{"kind": "Secret", "metadata": map[string]any{"name": DBSecret, "uid": parts[0], "resourceVersion": parts[1]},
		"immutable": parts[2] == "true", "data": map[string]any{"mysql_passwd": parts[3]}}, nil
}

// Patch 提交一个 JSON 补丁。补丁带上读取时的版本号，对象在检查之后被别人改过就会失败。
// 补丁内容写在私有目录的临时文件里，不出现在命令行上。
func (c *Cluster) Patch(ctx context.Context, obj Obj, ops []Obj, dir string) error {
	full := append([]Obj{{"op": "test", "path": "/metadata/resourceVersion", "value": str(obj, "metadata", "resourceVersion")}}, ops...)
	data, err := json.Marshal(full)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".patch-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	_, err = c.K(ctx, nil, "patch", ref(obj), "--type=json", "--patch-file", f.Name(), "-o", "name")
	return err
}
