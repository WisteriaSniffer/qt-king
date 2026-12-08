package mirror

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestWaitRoundWaitsForARoundInProgressAndGivesUpOnAStuckOne(t *testing.T) {
	home := t.TempDir()
	if WaitRound(context.Background(), home, time.Second, time.Millisecond, nil) {
		t.Fatal("没有任何轮次记录时不应该等")
	}
	running := &Global{Last: &Round{ID: "r1", Start: "2026-12-08T08:16:36+08:00"}}
	if err := SaveGlobal(home, running); err != nil {
		t.Fatal(err)
	}
	told := ""
	go func() {
		time.Sleep(40 * time.Millisecond)
		done := &Global{Last: &Round{ID: "r1", Start: running.Last.Start, End: "2026-12-08T08:17:00+08:00", OK: true}}
		if err := SaveGlobal(home, done); err != nil {
			t.Error(err)
		}
	}()
	began := time.Now()
	if WaitRound(context.Background(), home, 5*time.Second, 5*time.Millisecond, func(start string) { told = start }) {
		t.Fatal("这一轮结束之后应该返回已结束")
	}
	if waited := time.Since(began); waited < 30*time.Millisecond || waited > 2*time.Second {
		t.Fatalf("等待时长 %s 不对", waited)
	}
	if told != running.Last.Start {
		t.Fatalf("没有告诉操作人在等哪一轮：%q", told)
	}
	// 一轮失败但已经结束：有结束时间，不等。
	failed := &Global{Last: &Round{ID: "r2", Start: "s", End: "e"}}
	if err := SaveGlobal(home, failed); err != nil {
		t.Fatal(err)
	}
	if WaitRound(context.Background(), home, time.Second, time.Millisecond, nil) {
		t.Fatal("已经结束的失败轮次不应该等")
	}
	// 中途断掉的一轮永远不会结束：等到上限就返回，由调用方照常判断。
	if err := SaveGlobal(home, running); err != nil {
		t.Fatal(err)
	}
	began = time.Now()
	if !WaitRound(context.Background(), home, 60*time.Millisecond, 5*time.Millisecond, nil) {
		t.Fatal("等到上限仍没有结束时应该如实返回")
	}
	if time.Since(began) > 2*time.Second {
		t.Fatal("超过上限太久")
	}
	r, err := Assess(home, Scope{}, time.Hour, time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, reason := range r.Reasons {
		if strings.Contains(reason, "最近一轮还没有结束（开始于 "+running.Last.Start+"）") {
			found = true
		}
		if strings.Contains(reason, "没有成功（）") {
			t.Fatalf("进行中的一轮不应再被说成没有成功：%s", reason)
		}
	}
	if !found || r.Ready {
		t.Fatalf("没有结束的一轮应当如实说明且不算就绪：%v", r.Reasons)
	}
}
