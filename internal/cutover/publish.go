package cutover

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"qt-king/internal/qtcfg"
)

// liveObject 读取五个配置对象之一。Secret 只读密文那一个键。
func liveObject(ctx context.Context, cl *Cluster, object string) (Obj, error) {
	if object == DBSecret {
		return cl.DBCipher(ctx)
	}
	return cl.Get(ctx, "configmap/"+object)
}

// savedUID 是取快照时这个对象的 UID。对象被重建过就不能再按快照操作。
func savedUID(dest, object string) (string, error) {
	if _, isFile := qtcfg.Files[object]; isFile {
		o, err := savedConfigMap(dest, object)
		return uid(o), err
	}
	before, err := authBefore(dest)
	return before[object].UID, err
}

type publication struct {
	live    map[string]Obj
	desired map[string]string
	pending []string
}

func planPublication(ctx context.Context, cl *Cluster, dest string, toEE bool, candidate map[string]string) (*publication, error) {
	before, err := directionConfig(dest, rollback)
	if err != nil {
		return nil, err
	}
	if toEE {
		for cm, key := range qtcfg.Files {
			original, err := os.ReadFile(filepath.Join(dest, "original", key))
			if err != nil || string(original) != before[cm] {
				return nil, errors.New("快照里的原始配置副本与保存的对象不一致：" + cm)
			}
		}
		auth, err := stagedAuth(dest)
		if err != nil {
			return nil, err
		}
		full := map[string]string{}
		for k, v := range candidate {
			full[k] = v
		}
		for k, v := range auth {
			full[k] = v
		}
		candidate = full
	}
	live := map[string]Obj{}
	for _, object := range objectOrder {
		o, err := liveObject(ctx, cl, object)
		if err != nil {
			return nil, err
		}
		want, err := savedUID(dest, object)
		if err != nil {
			return nil, err
		}
		if uid(o) != want {
			return nil, errors.New("活动的配置对象已被重建：" + object)
		}
		live[object] = o
	}
	var release map[string]string
	if released(dest) {
		if release, err = directionConfig(dest, forward); err != nil {
			return nil, err
		}
		if len(release) != len(objectOrder) || (toEE && !sameValues(candidate, release)) {
			return nil, errors.New("这个快照已经锁定了发布版本，候选与它不同。用同一版本重试，或者重新取快照")
		}
	} else if toEE {
		release = candidate
	} else {
		return nil, errors.New("快照里没有本工具的发布记录，无从还原")
	}
	desired := before
	if toEE {
		desired = release
	}
	var pending []string
	for _, object := range objectOrder {
		current := str(live[object], "data", keyOf(object))
		if current == desired[object] {
			continue
		}
		if current != before[object] && current != release[object] {
			return nil, errors.New("活动配置被本工具之外的操作改过，已停止：" + object)
		}
		if flag(live[object], "immutable") {
			return nil, errors.New("这个配置对象不可变，只能由原发布系统处理：" + object)
		}
		pending = append(pending, object)
	}
	return &publication{live: live, desired: desired, pending: pending}, nil
}

// Publish 把五个配置对象改成所选方向的值，按固定顺序逐个提交，titan-env 最后。
// 只在全部业务组件停下之后执行，每提交一个之前都重新确认。journal 在第一次提交之前被调用，
// 参数是待更新的对象，调用方据此记下断点。
// 切到企业版时 candidate 是候选的三份配置；第一次发布时把完整的候选锁定为 release.json，之后不能更换。
func Publish(ctx context.Context, cl *Cluster, dest string, toEE bool, candidate map[string]string, journal func(pending []string) error, logf func(string, ...any)) error {
	plan, err := planPublication(ctx, cl, dest, toEE, candidate)
	if err != nil {
		return err
	}
	pending := plan.pending
	if len(pending) == 0 {
		logf("五个配置对象已经是目标值")
		return nil
	}
	logf("待更新：%s", strings.Join(pending, "、"))
	if err := stoppedWriters(ctx, cl); err != nil {
		return err
	}
	if toEE && !released(dest) {
		if err := writeJSON(filepath.Join(dest, "release.json"), plan.desired); err != nil {
			return err
		}
	}
	if journal != nil {
		if err := journal(pending); err != nil {
			return err
		}
	}
	for _, object := range pending {
		if err := stoppedWriters(ctx, cl); err != nil {
			return err
		}
		key := keyOf(object)
		if err := cl.Patch(ctx, plan.live[object], []Obj{{"op": "replace", "path": "/data/" + key, "value": plan.desired[object]}}, dest); err != nil {
			return err
		}
		logf("已更新 %s/%s", object, key)
	}
	return stoppedWriters(ctx, cl)
}

func sameValues(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if other, ok := b[k]; !ok || other != v {
			return false
		}
	}
	return true
}

// checkPublished 确认五个活动对象全部是 desired 的值。
func checkPublished(ctx context.Context, cl *Cluster, desired map[string]string) error {
	for _, cm := range fileOrder {
		current, err := cl.Get(ctx, "configmap/"+cm)
		if err != nil {
			return err
		}
		if str(current, "data", qtcfg.Files[cm]) != desired[cm] {
			return errors.New("三份活动配置还没有全部切到所选方向，请先核对 " + cm)
		}
	}
	return checkAuth(ctx, cl, desired)
}

// checkAuth 确认活动的密文和登录名是 desired 的值。
func checkAuth(ctx context.Context, cl *Cluster, desired map[string]string) error {
	secret, err := cl.DBCipher(ctx)
	if err != nil {
		return err
	}
	if str(secret, "data", authKeys[DBSecret]) != desired[DBSecret] {
		return errors.New("当前的数据库密文与所选方向不符")
	}
	env, err := cl.Get(ctx, "configmap/"+EnvCM)
	if err != nil {
		return err
	}
	actual, err := loginEnv(str(env, "data", authKeys[EnvCM]), "")
	if err != nil {
		return err
	}
	if want, err := loginEnv(desired[EnvCM], ""); err != nil || actual != want {
		return errors.New("当前的业务数据库登录名与所选方向不符")
	}
	return nil
}

// dbFields 取出三份配置里的数据库地址字段，顺序与各探针的期望值一致。
func dbFields(data map[string]string) (java, web []string, patrol string, err error) {
	for _, k := range []string{"ip", "port", "clusterNodes"} {
		v, err := qtcfg.PropertyValue(data["titan-java-config"], "mysql."+k)
		if err != nil {
			return nil, nil, "", err
		}
		java = append(java, v)
	}
	for _, k := range []string{"web.ip", "web.port", "agent_monitor.ip", "agent_monitor.port"} {
		v, err := qtcfg.PropertyValue(data["titan-php-config"], "db."+k)
		if err != nil {
			return nil, nil, "", err
		}
		web = append(web, v)
	}
	patrol, err = qtcfg.PatrolEndpoint(data["patrol-config"])
	return java, web, patrol, err
}

// checkActiveFields 确认三份活动配置里的数据库地址就是 desired 的地址。
func checkActiveFields(ctx context.Context, cl *Cluster, desired map[string]string) error {
	current := map[string]string{}
	for cm, key := range qtcfg.Files {
		o, err := cl.Get(ctx, "configmap/"+cm)
		if err != nil {
			return err
		}
		current[cm] = str(o, "data", key)
	}
	gj, gw, gp, err := dbFields(current)
	if err != nil {
		return err
	}
	wj, ww, wp, err := dbFields(desired)
	if err != nil {
		return err
	}
	if strings.Join(gj, "\x00") != strings.Join(wj, "\x00") || strings.Join(gw, "\x00") != strings.Join(ww, "\x00") || gp != wp {
		return errors.New("活动配置的数据库地址与所选方向不符")
	}
	return nil
}
