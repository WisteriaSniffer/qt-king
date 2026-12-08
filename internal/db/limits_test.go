package db

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"qt-king/internal/config"
)

// 下面是一个只会几句话的数据库替身，用真实的驱动去连它，用来验证对端不回话时程序会自己停下来。
// 它认得登录、返回一行一列的查询和不返回结果的语句；语句里带 MUTE 时不回话，带 STALL 时只发第一行。

func packet(seq byte, payload []byte) []byte {
	n := len(payload)
	return append([]byte{byte(n), byte(n >> 8), byte(n >> 16), seq}, payload...)
}

func readPacket(c net.Conn) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(c, head[:]); err != nil {
		return nil, err
	}
	payload := make([]byte, int(head[0])|int(head[1])<<8|int(head[2])<<16)
	_, err := io.ReadFull(c, payload)
	return payload, err
}

var (
	okPacket  = []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
	eofPacket = []byte{0xfe, 0x00, 0x00, 0x02, 0x00}
	// 一列，名字是 c，可变长字符串。
	columnPacket = []byte{3, 'd', 'e', 'f', 0, 0, 0, 1, 'c', 0, 0x0c, 45, 0, 0, 1, 0, 0, 0xfd, 0, 0, 0, 0, 0}
)

func greeting() []byte {
	p := []byte{10}
	p = append(p, "5.7.25-fake\x00"...)
	p = append(p, 1, 0, 0, 0)        // 连接编号
	p = append(p, "12345678\x00"...) // 口令随机数的前半段和填充
	p = append(p, 0x0d, 0xa2)        // 能力标志低位：4.1 协议、安全连接、事务
	p = append(p, 45, 2, 0)          // 字符集和状态
	p = append(p, 0x2a, 0x00, 21)    // 能力标志高位：认证插件；随机数长度
	p = append(p, make([]byte, 10)...)
	p = append(p, "123456789012\x00"...)
	return append(p, "mysql_native_password\x00"...)
}

func fakeSession(c net.Conn, greets bool) {
	defer c.Close()
	if !greets {
		io.Copy(io.Discard, c) // 接了连接，一个字节也不发
		return
	}
	c.Write(packet(0, greeting()))
	if _, err := readPacket(c); err != nil {
		return
	}
	c.Write(packet(2, okPacket))
	for {
		p, err := readPacket(c)
		if err != nil || len(p) == 0 || p[0] == 0x01 {
			return
		}
		query := string(p[1:])
		switch {
		case p[0] != 0x03:
			c.Write(packet(1, okPacket))
		case strings.Contains(query, "MUTE"):
		case strings.HasPrefix(query, "SELECT"):
			value := "1"
			if strings.Contains(query, "max_allowed_packet") {
				value = "16777216"
			}
			out := packet(1, []byte{1})
			out = append(out, packet(2, columnPacket)...)
			out = append(out, packet(3, eofPacket)...)
			out = append(out, packet(4, append([]byte{byte(len(value))}, value...))...)
			if !strings.Contains(query, "STALL") {
				out = append(out, packet(5, eofPacket)...)
			}
			c.Write(out)
		default:
			c.Write(packet(1, okPacket))
		}
	}
}

func fakeServer(t *testing.T, greets bool) config.Side {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var open []net.Conn
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for _, c := range open {
			c.Close()
		}
		mu.Unlock()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			open = append(open, c)
			mu.Unlock()
			go fakeSession(c, greets)
		}
	}()
	return config.Side{Label: "CE", Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, Tenant: "t", User: "u", Password: "p", Version: "x"}
}

// shorten 把时限调短，测试结束时还原。
func shorten(t *testing.T, target *time.Duration, to time.Duration) {
	t.Helper()
	old := *target
	*target = to
	t.Cleanup(func() { *target = old })
}

// within 执行 fn，要求它在 limit 之内返回。超过就说明程序还在等对端。
func within(t *testing.T, limit time.Duration, what string, fn func()) time.Duration {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() { fn(); close(done) }()
	select {
	case <-done:
		return time.Since(start)
	case <-time.After(limit):
		t.Fatalf("%s：%s 过去了还没有返回", what, limit)
		return 0
	}
}

func TestStatementsRunNormallyThroughTheBoundedConnection(t *testing.T) {
	side := fakeServer(t, true)
	ctx := context.Background()
	s, err := Open(ctx, side, Options{Init: []string{"SET SESSION time_zone = '+00:00'"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows, err := s.Query(ctx, "SELECT 1")
	if err != nil || len(rows) != 1 || Str(rows[0][0]) != "1" {
		t.Fatalf("查询结果不对：%v %v", rows, err)
	}
	if err := s.Exec(ctx, "DELETE FROM t"); err != nil {
		t.Fatal(err)
	}
	var seen []string
	if err := s.Stream(ctx, "SELECT 1", func(row [][]byte) error { seen = append(seen, string(row[0])); return nil }); err != nil || len(seen) != 1 || seen[0] != "1" {
		t.Fatalf("逐行读取的结果不对：%v %v", seen, err)
	}
}

func TestMuteServerIsAbandonedAtTheStatementLimit(t *testing.T) {
	shorten(t, &statementGrace, 150*time.Millisecond)
	side := fakeServer(t, true)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(Session) error
	}{
		{"查询", func(s Session) error { _, err := s.Query(ctx, "SELECT MUTE"); return err }},
		{"执行", func(s Session) error { return s.Exec(ctx, "UPDATE MUTE") }},
		{"逐行读取没有开头", func(s Session) error {
			return s.Stream(ctx, "SELECT MUTE", func([][]byte) error { return nil })
		}},
		{"逐行读取停在中途", func(s Session) error {
			rows := 0
			err := s.Stream(ctx, "SELECT STALL", func([][]byte) error { rows++; return nil })
			if rows != 1 {
				return errors.New("停住之前应读到一行")
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Open(ctx, side, Options{QueryTimeout: 150 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			took := within(t, 10*time.Second, "对端不回话的语句", func() { err = tc.run(s) })
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "已放弃这条连接") {
				t.Fatalf("应报超过客户端时限，实际：%v", err)
			}
			if took < 250*time.Millisecond {
				t.Fatalf("只等了 %s，早于语句时限加余量的 300 毫秒", took)
			}
			// 这条连接已经断开。之后的语句立即失败，不会换一条没有会话设置的新连接继续。
			within(t, 5*time.Second, "连接断开之后的语句", func() { err = s.Exec(ctx, "DELETE FROM t") })
			if err == nil {
				t.Fatal("连接断开之后的语句不应成功")
			}
		})
	}
}

func TestCallerDeadlineIsNotReportedAsTheStatementLimit(t *testing.T) {
	side := fakeServer(t, true)
	s, err := Open(context.Background(), side, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	within(t, 10*time.Second, "调用方自己的时限", func() { _, err = s.Query(ctx, "SELECT MUTE") })
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "已放弃这条连接") || !strings.Contains(err.Error(), "查询失败") {
		t.Fatalf("调用方的时限应按普通失败报告，实际：%v", err)
	}
}

func TestServerThatNeverGreetsIsAbandoned(t *testing.T) {
	shorten(t, &handshakeLimit, 300*time.Millisecond)
	side := fakeServer(t, false)
	var err error
	took := within(t, 10*time.Second, "不发握手的对端", func() { _, err = Open(context.Background(), side, Options{}) })
	if err == nil || !strings.Contains(err.Error(), "连不上 CE") {
		t.Fatalf("应报连不上，实际：%v", err)
	}
	if took < 250*time.Millisecond {
		t.Fatalf("只等了 %s，早于握手时限", took)
	}
}

func TestStreamCallbackErrorDoesNotWaitForUnreadPackets(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, fakeServer(t, true), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// 让回归时的清理也有终点。正常返回不应等到这个时限。
	s.(*conn).socket.SetReadDeadline(time.Now().Add(3 * time.Second))
	want := errors.New("下游写入失败")
	start := time.Now()
	err = s.Stream(ctx, "SELECT STALL", func([][]byte) error { return want })
	if !errors.Is(err, want) || time.Since(start) > time.Second {
		t.Fatalf("回调错误后等了 %s，返回 %v", time.Since(start), err)
	}
	if err := s.Exec(ctx, "UPDATE t"); err == nil {
		t.Fatal("未读完的连接继续处理了新语句")
	}
}

func TestStreamBudgetExcludesConsumerAndHonoursCaller(t *testing.T) {
	s, err := Open(context.Background(), fakeServer(t, true), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.(*conn).limit = 100 * time.Millisecond
	stopped, stop := context.WithCancel(context.Background())
	stop()
	if err := s.Stream(stopped, "SELECT 1", func([][]byte) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("查询发出前取消：%v", err)
	}
	err = s.Stream(context.Background(), "SELECT 1", func([][]byte) error {
		time.Sleep(210 * time.Millisecond)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Exec(context.Background(), "UPDATE t"); err != nil {
		t.Fatalf("正常读完后不能复用连接：%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err = s.Stream(ctx, "SELECT STALL", func([][]byte) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("回调期间取消没有生效：%v", err)
	}
}
