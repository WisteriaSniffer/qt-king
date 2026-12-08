package qtcfg

import "testing"

func configs(javaIP, phpIP, patrol string) map[string]string {
	return map[string]string{
		"titan-java-config": "# c\nmysql.ip=" + javaIP + "\nmysql.port = 2881\nmysql.clusterNodes=" + javaIP + ":2881\nmysql.user=root\n",
		"titan-php-config":  "db.web.ip=" + phpIP + "\ndb.web.port=2881\ndb.agent_monitor.ip=" + phpIP + "\ndb.agent_monitor.port=2881\n",
		"patrol-config":     "application:\n  name: patrol\n  mysqlConfig:\n    addr: " + patrol + "\n    user: root\nother:\n  mysqlConfig:\n    addr: ignored:1\n",
	}
}

func TestPointsAt(t *testing.T) {
	for _, patrol := range []string{"ob-svc:2881", `"ob-svc:2881"   # 注释`, "root:x@tcp(ob-svc:2881)/qt_patrol?charset=utf8mb4", "mysql://OB-SVC:2881/db"} {
		e, err := Read(configs("ob-svc", "ob-svc", patrol))
		if err != nil || !e.PointsAt("ob-svc:2881") {
			t.Errorf("巡检地址写成 %q 时应当认出指向 CE：%+v %v", patrol, e, err)
		}
	}
	// 三份配置里只要有一处指向别处，就不算指向 CE。
	for _, c := range []map[string]string{configs("198.51.100.231", "ob-svc", "ob-svc:2881"), configs("ob-svc", "198.51.100.231", "ob-svc:2881"), configs("ob-svc", "ob-svc", "198.51.100.231:3306")} {
		e, err := Read(c)
		if err != nil || e.PointsAt("ob-svc:2881") {
			t.Errorf("有一处指向别处时不应认为指向 CE：%+v %v", e, err)
		}
	}
}

func TestAmbiguousConfigIsAnError(t *testing.T) {
	c := configs("ob-svc", "ob-svc", "ob-svc:2881")
	c["titan-java-config"] += "mysql.ip=other\n"
	if _, err := Read(c); err == nil {
		t.Fatal("同一个属性出现两次时应当报错")
	}
	c = configs("ob-svc", "ob-svc", "ob-svc:2881")
	c["patrol-config"] = "application:\n  mysqlConfig:\n    user: root\n"
	if _, err := Read(c); err == nil {
		t.Fatal("读不到巡检地址时应当报错")
	}
}
