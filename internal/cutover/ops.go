package cutover

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
)

func savedObjects(dest string) ([]Obj, error) {
	var objects []Obj
	err := readJSON(filepath.Join(dest, "objects.json"), &objects)
	return objects, err
}

// stoppedWriters 要求所有使用数据库配置的对象都已停下，定时任务都已暂停。
func stoppedWriters(ctx context.Context, cl *Cluster) error {
	items, err := cl.Items(ctx, group)
	if err != nil {
		return err
	}
	var active []string
	for _, o := range items {
		if appKinds[kind(o)] && tracked(o) && outstanding(o) {
			active = append(active, ref(o))
		}
	}
	if len(active) > 0 {
		sort.Strings(active)
		return errors.New("仍有运行的业务对象或未暂停的任务：" + strings.Join(active, "、"))
	}
	return nil
}

// Persist the state at the start of each leg and the intent before an individual stop.
// A zero or suspended workload observed before our patch belongs to the operator.
type workloadStates map[string]string

const (
	stopOwner        = "cutover.qtsa.local/stopped-by"
	workloadRunning  = "running"
	workloadHeld     = "held"
	workloadStopping = "stopping"
)

func paused(o Obj) bool {
	switch kind(o) {
	case "Deployment", "StatefulSet":
		return num(o, 1, "spec", "replicas") == 0
	case "CronJob":
		return flag(o, "spec", "suspend")
	case "DaemonSet":
		return str(o, "spec", "template", "spec", "nodeSelector", hold) == "yes"
	}
	return false
}

func workloadState(saved, live Obj) (string, error) {
	r := ref(saved)
	if uid(live) == "" || uid(live) != uid(saved) {
		return "", fmt.Errorf("%s 缺失或已被重建，请核对快照", r)
	}
	if paused(live) {
		if r == Backup || r == Wisteria {
			return "", fmt.Errorf("%s 已停用，无法验证备份配置与清理目标", r)
		}
		return workloadHeld, nil
	}
	switch kind(saved) {
	case "Deployment", "StatefulSet":
		if a, b := num(saved, 1, "spec", "replicas"), num(live, 1, "spec", "replicas"); a != b {
			return "", fmt.Errorf("%s 的副本数已从 %d 变为 %d，请核对 HPA 或人工变更", r, a, b)
		}
		if kind(live) == "StatefulSet" && str(live, "spec", "persistentVolumeClaimRetentionPolicy", "whenScaled") == "Delete" {
			return "", errors.New(r + " 缩容会删除 PVC（whenScaled=Delete），不能这样停")
		}
	case "CronJob", "DaemonSet":
		if paused(saved) {
			return "", fmt.Errorf("%s 已从人工暂停状态恢复，请核对快照中的原值", r)
		}
	}
	return workloadRunning, nil
}

func captureWorkloads(ctx context.Context, cl *Cluster, dest string, resources []string) (workloadStates, error) {
	saved, err := savedObjects(dest)
	if err != nil {
		return nil, err
	}
	live, err := cl.Items(ctx, group)
	if err != nil {
		return nil, err
	}
	byRef := func(objects []Obj) map[string]Obj {
		out := map[string]Obj{}
		for _, o := range objects {
			out[ref(o)] = o
		}
		return out
	}
	original, current := byRef(saved), byRef(live)
	states := workloadStates{}
	for _, r := range resources {
		if has(current[r], "metadata", "annotations", stopOwner) {
			return nil, fmt.Errorf("%s 仍带停服归属标记，请核对上轮切换", r)
		}
		state, err := workloadState(original[r], current[r])
		if err != nil {
			return nil, err
		}
		states[r] = state
	}
	return states, nil
}

// Operate 停止或恢复一个组件，返回做了什么。
// 停止：Deployment 和 StatefulSet 把副本数改为 0，CronJob 暂停，titan-web 这个 DaemonSet 加一个没有节点满足的节点选择条件。
// 恢复：改回快照里的原值。恢复之前确认活动配置已经全部是所选方向的值。
func Operate(ctx context.Context, cl *Cluster, dest string, stop bool, resource, direction string) (string, error) {
	return operate(ctx, cl, dest, stop, resource, direction, "", nil, nil)
}

func operate(ctx context.Context, cl *Cluster, dest string, stop bool, resource, direction, cycle string, states workloadStates, persist func() error) (string, error) {
	objects, err := savedObjects(dest)
	if err != nil {
		return "", err
	}
	var saved Obj
	for _, o := range objects {
		if ref(o) == resource {
			saved = o
		}
	}
	if saved == nil {
		return "", errors.New(resource + " 不在快照里")
	}
	k := kind(saved)
	switch {
	case k != "Deployment" && k != "StatefulSet" && k != "DaemonSet" && k != "CronJob":
		return "", errors.New(resource + " 这类资源不由本工具停启")
	case k == "DaemonSet" && resource != "daemonset/titan-web":
		return "", errors.New("DaemonSet 的停启办法只对已核实的 titan-web 有效")
	case k != "CronJob" && !tracked(saved):
		return "", errors.New(resource + " 没有引用已核实的青藤配置")
	}
	obj, err := cl.Get(ctx, resource)
	if err != nil {
		return "", err
	}
	if uid(obj) != uid(saved) {
		return "", errors.New(resource + " 已被重建，请重新取快照核对")
	}
	if resource == Backup && !(backupConsumer(saved) && backupConsumer(obj)) {
		return "", errors.New("备份服务的共享配置挂载与现场基线不同")
	}
	owner := str(obj, "metadata", "annotations", stopOwner)
	if states != nil {
		if has(obj, "metadata", "annotations", stopOwner) && owner != cycle {
			return "", fmt.Errorf("%s 的停服标记属于另一轮", resource)
		}
		if (states[resource] == workloadStopping || (!stop && states[resource] == workloadRunning)) && paused(obj) && owner != cycle {
			// Our scale and annotation are one CAS patch. A zero without our
			// annotation came from another actor, even if our request was interrupted.
			if _, err := workloadState(saved, obj); err != nil {
				return "", err
			}
			states[resource] = workloadHeld
			if err := persist(); err != nil {
				return "", err
			}
		}
		switch states[resource] {
		case workloadRunning:
			// The same live object's resourceVersion guards the patch below.
			if stop {
				state, err := workloadState(saved, obj)
				if err != nil {
					return "", err
				}
				if state == workloadRunning {
					state = workloadStopping
				}
				states[resource] = state
				if err := persist(); err != nil {
					return "", err
				}
			}
		case workloadStopping, workloadHeld:
		default:
			return "", fmt.Errorf("缺少 %s 的停启记录", resource)
		}
		if states[resource] == workloadHeld {
			if !paused(obj) {
				return "", fmt.Errorf("%s 的人工暂停状态已变化，请核对", resource)
			}
			return "保留本次停服前的人工暂停状态", nil
		}
	}
	spec, old := dict(obj, "spec"), dict(saved, "spec")
	var ops []Obj
	var detail string
	switch k {
	case "Deployment", "StatefulSet":
		original, current := num(old, 1, "replicas"), num(spec, 1, "replicas")
		if stop && current != 0 && k == "StatefulSet" && str(spec, "persistentVolumeClaimRetentionPolicy", "whenScaled") == "Delete" {
			return "", errors.New(resource + " 缩容会删除 PVC（whenScaled=Delete），不能这样停")
		}
		if current != 0 && current != original {
			return "", fmt.Errorf("%s 的副本数已从 %d 变为 %d，请核对 HPA 或人工变更", resource, original, current)
		}
		target := original
		if stop {
			target = 0
		}
		if current != target {
			ops = []Obj{{"op": "add", "path": "/spec/replicas", "value": target}}
		}
		detail = fmt.Sprintf("副本数 %d → %d", current, target)
	case "CronJob":
		target := flag(old, "suspend")
		if stop {
			target = true
		}
		if flag(spec, "suspend") != target {
			if !stop && !has(old, "suspend") {
				ops = []Obj{{"op": "remove", "path": "/spec/suspend"}}
			} else {
				ops = []Obj{{"op": "add", "path": "/spec/suspend", "value": target}}
			}
		}
		detail = fmt.Sprintf("suspend → %v", target)
	default:
		original, selector := dict(old, "template", "spec", "nodeSelector"), dict(spec, "template", "spec", "nodeSelector")
		_, held := selector[hold]
		if _, used := original[hold]; used || (held && selector[hold] != "yes") {
			return "", errors.New("维护用的标签键已被占用，请核对 DaemonSet 原来的节点选择条件")
		}
		path := "/spec/template/spec/nodeSelector"
		child := path + "/" + strings.ReplaceAll(hold, "/", "~1")
		if stop {
			labelled, err := cl.K(ctx, nil, "get", "nodes", "-l", hold, "-o", "name")
			if err != nil {
				return "", err
			}
			if strings.TrimSpace(labelled) != "" {
				return "", errors.New("有节点带着维护标签，这个条件停不住 titan-web")
			}
			if !held {
				if has(spec, "template", "spec", "nodeSelector") {
					ops = []Obj{{"op": "add", "path": child, "value": "yes"}}
				} else {
					ops = []Obj{{"op": "add", "path": path, "value": map[string]any{hold: "yes"}}}
				}
			}
			detail = "加上没有节点满足的选择条件"
		} else {
			if held {
				remove := child
				if len(selector) == 1 && !has(old, "template", "spec", "nodeSelector") {
					remove = path
				}
				ops = []Obj{{"op": "remove", "path": remove}}
			}
			detail = "撤销维护用的选择条件"
		}
	}
	if !stop && len(ops) > 0 {
		desired, err := directionConfig(dest, direction)
		if err != nil {
			return "", err
		}
		if err := checkPublished(ctx, cl, desired); err != nil {
			return "", err
		}
		if resource == Backup {
			items, err := cl.Items(ctx, runtimeGroup)
			if err != nil {
				return "", err
			}
			if _, err := backupInputs(ctx, cl, items, desired, false, false); err != nil {
				return "", err
			}
		}
	}
	if len(ops) == 0 {
		return "已符合：" + detail, nil
	}
	if states != nil {
		path := "/metadata/annotations/" + strings.ReplaceAll(stopOwner, "/", "~1")
		if stop {
			if dict(obj, "metadata", "annotations") == nil {
				ops = append(ops, Obj{"op": "add", "path": "/metadata/annotations", "value": map[string]string{stopOwner: cycle}})
			} else {
				ops = append(ops, Obj{"op": "add", "path": path, "value": cycle})
			}
		} else if owner == cycle {
			ops = append(ops, Obj{"op": "remove", "path": path})
		}
	}
	return detail, cl.Patch(ctx, obj, ops, dest)
}
