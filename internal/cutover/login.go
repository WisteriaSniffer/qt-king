package cutover

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"qt-king/internal/config"
	"qt-king/internal/db"
)

type appRoute struct {
	side                        config.Side
	host, port, login, password string
}

func (s *Switch) appRoute(ctx context.Context, toEE bool, auth map[string]string) (appRoute, error) {
	c := s.Cfg
	login, err := loginEnv(auth[EnvCM], "")
	if err != nil {
		return appRoute{}, err
	}
	r := appRoute{side: c.EE, host: strings.Trim(c.AppHost, "[]"), port: strconv.Itoa(c.AppPort), login: login, password: c.AppPassword}
	account, suffix, _ := strings.Cut(login, "@")
	if toEE {
		if login != c.AppLogin {
			return r, errors.New("候选登录名与 APP_LOGIN 不符")
		}
	} else {
		r.side = c.CE
		r.host, r.port, err = net.SplitHostPort(c.CEEndpoint)
		if err != nil {
			return r, err
		}
		r.password = c.CEAppPassword
		if r.password == "" && account == c.CE.User {
			r.password = c.CE.Password
		}
	}
	tenant, cluster, hasCluster := strings.Cut(suffix, "#")
	if account == "" || tenant != r.side.Tenant || (hasCluster && cluster != r.side.Cluster) {
		return r, errors.New("应用登录名的账号、租户或集群与目标不符")
	}
	if r.password == "" || strings.ContainsRune(r.password, 0) {
		return r, fmt.Errorf("%s 应用口令缺失或含非法字符，请核对 .env", r.side.Label)
	}
	r.side.User, r.side.Password = account, r.password
	return r, CipherMatches(ctx, s.Cl, r.password, auth[DBSecret])
}
func (r appRoute) probe(ctx context.Context, cl *Cluster, pod, container, client, schema string) error {
	options := "[client]\npassword=\"" + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\r", `\r`, "\n", `\n`, "\t", `\t`).Replace(r.password) + "\"\n"
	args := []string{"exec", "-i", pod, "-c", container, "--", "env", "MYSQL_TEST_LOGIN_FILE=/dev/null", client, "--defaults-file=/dev/stdin", "--protocol=TCP", "--connect-timeout=8", "-h", r.host, "-P", r.port, "-u", r.login, "--batch", "--skip-column-names"}
	query := db.IdentityQuery + ", SUBSTRING_INDEX(CURRENT_USER(),'@',1)"
	if schema != "" {
		args = append(args, "--database="+schema)
		query += ", DATABASE()"
	}
	out, err := cl.K(ctx, []byte(options), append(args, "-e", query)...)
	f := strings.Split(strings.TrimSuffix(out, "\n"), "\t")
	wantFields := 4
	if schema != "" {
		wantFields++
	}
	if err != nil || len(f) != wantFields || f[3] != r.side.User || (schema != "" && f[4] != schema) {
		return fmt.Errorf("%s/%s 经 %s 的 %s 业务账号或选库验证失败", pod, container, net.JoinHostPort(r.host, r.port), r.side.Label)
	}
	return (db.Identity{OBVersion: f[0], Edition: f[1], Tenant: f[2]}).Verify(r.side)
}
func (s *Switch) exits(side string) []string {
	if side == "CE" && len(s.Cfg.CEProbeContainers) > 0 {
		return s.Cfg.CEProbeContainers
	}
	return s.Cfg.ProbeContainers
}

func (s *Switch) fromEgress(ctx context.Context, r appRoute) error {
	exits := s.exits(r.side.Label)
	if len(exits) == 0 {
		return errors.New("请用 PROBE_CONTAINERS 指定各类实际业务出口")
	}
	for _, item := range exits {
		resource, rest, _ := strings.Cut(item, "/")
		isController := resource == "deployment" || resource == "statefulset" || resource == "daemonset"
		spec := item
		if isController {
			spec = rest
		}
		m := probe.FindStringSubmatch(spec)
		if m == nil {
			return errors.New("PROBE_CONTAINERS 使用 Pod名/容器名 或 控制器类型/名字/容器名，可追加 =客户端")
		}
		client := m[3]
		if client == "" {
			client = "mysql"
		}
		pods := []string{m[1]}
		if isController {
			items, err := s.Cl.Items(ctx, runtimeGroup)
			if err != nil {
				return err
			}
			pods = nil
			for _, o := range items {
				if ref(o) == resource+"/"+m[1] {
					owned, err := readyPods(items, o)
					if err != nil {
						return err
					}
					for _, p := range owned {
						pods = append(pods, name(p))
					}
					break
				}
			}
			if len(pods) == 0 {
				return fmt.Errorf("出口 %s 没有就绪副本", item)
			}
		}
		for _, pod := range pods {
			if err := r.probe(ctx, s.Cl, pod, m[2], client, ""); err != nil {
				return err
			}
			s.Logf("%s/%s 经 %s 已核对 %s 业务账号和租户", pod, m[2], net.JoinHostPort(r.host, r.port), r.side.Label)
		}
	}
	return nil
}
func (s *Switch) ceProof(rec *Record, auth map[string]string) string {
	data, _ := json.Marshal([]any{rec.Cycle, rec.Snapshot, rec.ChangeID, rec.NamespaceUID, route(s.Cfg.CE), s.Cfg.CEEndpoint, s.exits("CE"), auth[EnvCM], auth[DBSecret]})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
func (s *Switch) Probe(ctx context.Context, auth map[string]string) error {
	r, err := s.appRoute(ctx, true, auth)
	if err != nil {
		return err
	}
	return s.fromEgress(ctx, r)
}
