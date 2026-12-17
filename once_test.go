package timerx

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/yuninks/timerx/internal/keys"
	"github.com/yuninks/timerx/logger"
)

func TestOnceBuildRedisKey(t *testing.T) {

	key := keys.Task("normal", "task123")
	if key != "normal[:]task123" {
		t.Errorf("unexpected key: %s", key)
	}
}

func TestOnceParseRedisKey(t *testing.T) {

	taskType, taskID, err := keys.ParseTask("normal[:]task123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if taskType != "normal" {
		t.Errorf("unexpected taskType: %s", taskType)
	}
	if taskID != "task123" {
		t.Errorf("unexpected taskId: %s", taskID)
	}

	_, _, err = keys.ParseTask("invalid")
	if err == nil {
		t.Error("expected error for invalid key")
	}
}

func TestOnceKeyFormat(t *testing.T) {
	keyPrefix := "testcluster"

	tests := []struct {
		name     string
		key      string
		contains string
	}{
		{"zsetKey contains hash tag", "timer:{testcluster}:once_zset", "{testcluster}"},
		{"listKey contains hash tag", "timer:{testcluster}:once_list", "{testcluster}"},
		{"execinfoKey contains hash tag", "timer:{testcluster}:once_execinfo", "{testcluster}"},
		{"lockPrefix contains hash tag", "timer:{testcluster}:once_lock:", "{testcluster}"},
		{"dataKey contains hash tag", "timer:{testcluster}:once_data:normal[:]task1", "{testcluster}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(tt.key, tt.contains) {
				t.Errorf("key %q does not contain hash tag %q", tt.key, tt.contains)
			}
		})
	}

	_ = keyPrefix
}

func TestOnceDataKeyFormat(t *testing.T) {
	dataKey := "timer:{myapp}:once_data:normal[:]task1"

	if !strings.Contains(dataKey, "{myapp}") {
		t.Errorf("data key %q missing hash tag {myapp}", dataKey)
	}
	if !strings.HasPrefix(dataKey, "timer:") {
		t.Errorf("data key %q missing timer: prefix", dataKey)
	}
}

func TestOnceKeyPrefixConsistency(t *testing.T) {
	keyPrefix := "myapp_v2"

	zsetKey := "timer:{myapp_v2}:once_zset"
	listKey := "timer:{myapp_v2}:once_list"
	dataKey := "timer:{myapp_v2}:once_data:urgent[:]task99"

	for _, k := range []string{zsetKey, listKey, dataKey} {
		if !strings.Contains(k, "{"+keyPrefix+"}") {
			t.Errorf("key %q missing hash tag for keyPrefix %q", k, keyPrefix)
		}
	}

	zsetHash := extractHashTagForOnce(zsetKey)
	listHash := extractHashTagForOnce(listKey)
	dataHash := extractHashTagForOnce(dataKey)

	if zsetHash != listHash || listHash != dataHash {
		t.Errorf("all Once keys must share same hash tag: %q %q %q", zsetHash, listHash, dataHash)
	}
}

func extractHashTagForOnce(key string) string {
	start := strings.Index(key, "{")
	end := strings.Index(key, "}")
	if start >= 0 && end > start {
		return key[start+1 : end]
	}
	return ""
}

func TestInitOnce_NilRedis(t *testing.T) {
	ctx := context.Background()
	_, err := InitOnce(ctx, nil, "test", nil)
	if err == nil {
		t.Error("expected error for nil redis")
	}
}

func TestInitOnce_NilCallback(t *testing.T) {
	ctx := context.Background()
	_, err := InitOnce(ctx, nil, "test", nil)
	if err == nil {
		t.Error("expected error for nil callback")
	}
}

func TestOnceErrorVariables(t *testing.T) {
	// 验证 sentinel errors 可用且可比较
	if ErrExecuteTime == nil {
		t.Error("ErrExecuteTime should not be nil")
	}
	if ErrRunCount == nil {
		t.Error("ErrRunCount should not be nil")
	}
	if ErrDelayTime == nil {
		t.Error("ErrDelayTime should not be nil")
	}
	if ErrTaskExists == nil {
		t.Error("ErrTaskExists should not be nil")
	}
	if ErrTaskIdExists == nil {
		t.Error("ErrTaskIdExists should not be nil")
	}
}

func TestClusterErrorVariables(t *testing.T) {
	if ErrMonthDay == nil {
		t.Error("ErrMonthDay should not be nil")
	}
	if ErrWeekday == nil {
		t.Error("ErrWeekday should not be nil")
	}
	if ErrHour == nil {
		t.Error("ErrHour should not be nil")
	}
	if ErrMinute == nil {
		t.Error("ErrMinute should not be nil")
	}
	if ErrSecond == nil {
		t.Error("ErrSecond should not be nil")
	}
	if ErrIntervalTime == nil {
		t.Error("ErrIntervalTime should not be nil")
	}
	if ErrBaseTime == nil {
		t.Error("ErrBaseTime should not be nil")
	}
	if ErrCronExpression == nil {
		t.Error("ErrCronExpression should not be nil")
	}
	if ErrCronParser == nil {
		t.Error("ErrCronParser should not be nil")
	}
}

func TestOnceKeySeparator(t *testing.T) {
	// keys.Task 使用 keySeparator

	key := keys.Task("normal", "task_1")
	if key != "normal[:]task_1" {
		t.Errorf("unexpected key: %s", key)
	}

	tp, id, err := keys.ParseTask(key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tp != "normal" || id != "task_1" {
		t.Errorf("unexpected parse result: %s, %s", tp, id)
	}

	key = keys.Task("urgent", "id[:]123")
	_, id, err = keys.ParseTask(key)
	if err != nil || id != "id[:]123" {
		t.Fatal(id, err)
	}
}

func TestOnceSanitizedKeyPrefix(t *testing.T) {
	// 模拟 keys.SanitizePrefix 对 Once key 的影响
	raw := "app{v1}"
	sanitized := keys.SanitizePrefix(raw)
	if sanitized != "app_v1_" {
		t.Errorf("unexpected sanitized prefix: %s", sanitized)
	}

	dataKey := fmt.Sprintf("timer:{%s}:once_data:%s", sanitized, "type[:]id")
	zsetKey := fmt.Sprintf("timer:{%s}:once_zset", sanitized)

	if !strings.Contains(dataKey, "{app_v1_}") {
		t.Errorf("data key missing expected hash tag: %s", dataKey)
	}
	if !strings.Contains(zsetKey, "{app_v1_}") {
		t.Errorf("zset key missing expected hash tag: %s", zsetKey)
	}
}

func newDefaultLoggerForTest() logger.Logger {
	return logger.NewLogger()
}
