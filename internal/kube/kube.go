// Package kube 通过管理机上已有的 kubectl 访问集群，不引入 Kubernetes 的客户端库。
package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strings"

	"qt-king/internal/qtcfg"
)

// Runner 执行一条 kubectl 命令，测试里换成替身。
type Runner interface {
	Run(ctx context.Context, stdin []byte, args ...string) ([]byte, error)
}

// Kubectl 调用真实的 kubectl，固定上下文和命名空间。
type Kubectl struct {
	Binary     string
	Kubeconfig string
	Context    string
	Namespace  string
}

func (k Kubectl) Run(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	full := []string{"--namespace", k.Namespace, "--request-timeout=30s"}
	if k.Context != "" {
		full = append([]string{"--context", k.Context}, full...)
	}
	if k.Kubeconfig != "" {
		full = append([]string{"--kubeconfig", k.Kubeconfig}, full...)
	}
	binary := k.Binary
	if binary == "" {
		binary = "kubectl"
	}
	cmd := exec.CommandContext(ctx, binary, append(full, args...)...)
	cmd.Stdin = bytes.NewReader(stdin)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return nil, failure(args, errOut.String())
	}
	return out.Bytes(), nil
}

// ConfigFile 取一个 ConfigMap 里某个文件的内容。
func ConfigFile(ctx context.Context, r Runner, name, key string) (string, error) {
	out, err := r.Run(ctx, nil, "get", "configmap/"+name, "-o", "json")
	if err != nil {
		return "", err
	}
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(out, &cm); err != nil {
		return "", fmt.Errorf("configmap/%s 的内容无法解析", name)
	}
	value, ok := cm.Data[key]
	if !ok {
		return "", fmt.Errorf("configmap/%s 里没有 %s", name, key)
	}
	return value, nil
}

// Endpoints 读出青藤三份活动配置里的数据库地址。
func Endpoints(ctx context.Context, r Runner) (qtcfg.Endpoints, error) {
	configs := map[string]string{}
	for name, key := range qtcfg.Files {
		text, err := ConfigFile(ctx, r, name, key)
		if err != nil {
			return qtcfg.Endpoints{}, err
		}
		configs[name] = text
	}
	return qtcfg.Read(configs)
}

var patchReason = regexp.MustCompile(`\((Conflict|Invalid|Forbidden|NotFound|Unauthorized)\)`)

// failure 把 kubectl 的报错变成可以显示的错误。服务端的报错有时会带出请求里的值：
// 补丁只给原因类别，容器内执行不带出任何输出，其余只取第一行。
func failure(args []string, stderr string) error {
	for _, a := range args {
		switch a {
		case "patch":
			reason := "补丁失败"
			if m := patchReason.FindStringSubmatch(stderr); m != nil {
				reason = m[1]
			}
			return fmt.Errorf("kubectl patch：%s；重新检查对象状态和权限", reason)
		case "exec":
			return fmt.Errorf("无法在指定容器里执行，请核对容器、权限及所需的解释器")
		}
	}
	first, _, _ := strings.Cut(strings.TrimSpace(stderr), "\n")
	return fmt.Errorf("kubectl %s 失败：%s", args[0], first)
}
