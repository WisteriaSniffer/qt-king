// Package cutover 把青藤的数据源在 CE 和企业版之间整体切换：停组件、对齐、发布五个配置对象、恢复、核对。
// 逻辑移植自 scripts/qtcut.py 和 scripts/qtswitch.py，行为保持一致。
package cutover

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"qt-king/internal/qtcfg"
)

const (
	EnvCM        = "titan-env"
	DBSecret     = "titan-all-secrets"
	group        = "deployments,statefulsets,daemonsets,cronjobs,jobs,hpa,pods,services,endpoints,networkpolicies,pvc"
	runtimeGroup = "deployments,statefulsets,daemonsets,replicasets,pods"
	hold         = "cutover.qtsa.local/hold"
	Backup       = "deployment/titan-backup"
	Wisteria     = "deployment/titan-wisteria"
	javaJSON     = "/data/app/titan-config/java.json"
	sharedJSON   = "/data/titan-dfs/titan-backup/java.json"
	upgradeJSON  = "/data/upgradetool/titan-config/java.json"
)

// authKeys 是两个账号对象里各自存放业务账号信息的键。
var authKeys = map[string]string{DBSecret: "mysql_passwd", EnvCM: "titan-env.yml"}

// fileOrder 固定三份配置的处理顺序，发布记录依赖这个顺序。
var fileOrder = []string{"titan-java-config", "titan-php-config", "patrol-config"}

// objectOrder 是五个配置对象的发布顺序：三份配置，然后是密文，最后是会触发钩子的 titan-env。
var objectOrder = append(append([]string{}, fileOrder...), DBSecret, EnvCM)

func keyOf(object string) string {
	if key, ok := qtcfg.Files[object]; ok {
		return key
	}
	return authKeys[object]
}

var appKinds = map[string]bool{"Deployment": true, "StatefulSet": true, "DaemonSet": true, "CronJob": true, "Job": true, "Pod": true}

// Obj 是 kubectl 返回的一个对象。
type Obj = map[string]any

func dig(o any, path ...string) any {
	for _, p := range path {
		m, ok := o.(map[string]any)
		if !ok {
			return nil
		}
		o = m[p]
	}
	return o
}

func str(o any, path ...string) string {
	s, _ := dig(o, path...).(string)
	return s
}

func has(o any, path ...string) bool { return dig(o, path...) != nil }

func num(o any, fallback int, path ...string) int {
	if f, ok := dig(o, path...).(float64); ok {
		return int(f)
	}
	return fallback
}

func flag(o any, path ...string) bool {
	b, _ := dig(o, path...).(bool)
	return b
}

func dict(o any, path ...string) map[string]any {
	m, _ := dig(o, path...).(map[string]any)
	return m
}

func list(o any, path ...string) []Obj {
	items, _ := dig(o, path...).([]any)
	out := make([]Obj, 0, len(items))
	for _, it := range items {
		if m, ok := it.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func name(o Obj) string { return str(o, "metadata", "name") }
func kind(o Obj) string { return str(o, "kind") }
func uid(o Obj) string  { return str(o, "metadata", "uid") }
func ref(o Obj) string  { return strings.ToLower(kind(o)) + "/" + name(o) }

func podSpec(o Obj) Obj {
	spec := dict(o, "spec")
	switch kind(o) {
	case "CronJob":
		return dict(spec, "jobTemplate", "spec", "template", "spec")
	case "Pod":
		return spec
	}
	return dict(spec, "template", "spec")
}

// references 只返回引用的名称，不返回环境变量的值或凭据。
func references(o Obj) (maps, secrets map[string]bool) {
	maps, secrets = map[string]bool{}, map[string]bool{}
	add := func(set map[string]bool, v string) {
		if v != "" {
			set[v] = true
		}
	}
	p := podSpec(o)
	for _, v := range list(p, "volumes") {
		for _, source := range append([]Obj{v}, list(v, "projected", "sources")...) {
			add(maps, str(source, "configMap", "name"))
			add(secrets, str(source, "secret", "secretName"))
			add(secrets, str(source, "secret", "name"))
		}
	}
	for _, c := range append(list(p, "containers"), list(p, "initContainers")...) {
		for _, env := range list(c, "env") {
			add(maps, str(env, "valueFrom", "configMapKeyRef", "name"))
			add(secrets, str(env, "valueFrom", "secretKeyRef", "name"))
		}
		for _, source := range list(c, "envFrom") {
			add(maps, str(source, "configMapRef", "name"))
			add(secrets, str(source, "secretRef", "name"))
		}
	}
	return maps, secrets
}

func usesConfig(o Obj) bool {
	maps, _ := references(o)
	for cm := range qtcfg.Files {
		if maps[cm] {
			return true
		}
	}
	return false
}

// backupConsumer 判断对象是不是按现场基线挂载共享目录的备份服务。它启动时读取共享的 java.json。
func backupConsumer(o Obj) bool {
	if ref(o) != Backup && kind(o) != "Pod" {
		return false
	}
	spec := podSpec(o)
	volumes := map[string]bool{}
	for _, v := range list(spec, "volumes") {
		if str(v, "persistentVolumeClaim", "claimName") == "titan-dfs" {
			volumes[name2(v)] = true
		}
	}
	for _, c := range list(spec, "containers") {
		if name2(c) != "titan-backup" {
			continue
		}
		for _, m := range list(c, "volumeMounts") {
			if volumes[name2(m)] && strings.TrimRight(str(m, "mountPath"), "/") == "/data/titan-dfs" && str(m, "subPath") == "" && str(m, "subPathExpr") == "" {
				return true
			}
		}
	}
	return false
}

func name2(o Obj) string { return str(o, "name") }

// tracked 判断对象是否使用数据库配置：直接引用三份配置之一，或者是备份服务。
func tracked(o Obj) bool { return usesConfig(o) || ref(o) == Backup || backupConsumer(o) }

// outstanding 判断对象是否还在运行或可能再启动。
func outstanding(o Obj) bool {
	spec, st := dict(o, "spec"), dict(o, "status")
	switch kind(o) {
	case "StatefulSet", "Deployment":
		return num(spec, 1, "replicas") != 0 || num(st, 0, "replicas") != 0
	case "DaemonSet":
		return num(st, 0, "desiredNumberScheduled") != 0 || num(st, 0, "currentNumberScheduled") != 0
	case "Pod":
		phase := str(st, "phase")
		return phase != "Succeeded" && phase != "Failed"
	case "CronJob":
		return !flag(spec, "suspend") || len(list(st, "active")) > 0
	}
	done := false
	for _, c := range list(st, "conditions") {
		if (str(c, "type") == "Complete" || str(c, "type") == "Failed") && str(c, "status") == "True" {
			done = true
		}
	}
	return num(st, 0, "active") != 0 || (!done && !flag(spec, "suspend"))
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("%s 无法解析：%w", path, err)
	}
	return nil
}

// writeJSON 原子地写入，并把目录项落盘。
func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(path, append(data, '\n'))
}

func writeFile(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
