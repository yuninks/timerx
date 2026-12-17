package oncestore

import (
	"testing"
	"time"

	"github.com/yuninks/timerx/internal/schedule"
)

func TestOnceExtendData(t *testing.T) {
	taskTimes := []time.Time{
		time.Now().Add(10 * time.Second),
		time.Now().Add(5 * time.Second),
		time.Now().Add(15 * time.Second),
	}

	ed := payload{
		TaskTimes: taskTimes,
		Data:      "test data",
		RunCount:  0,
		JobType:   Once,
	}

	if len(ed.TaskTimes) != 3 {
		t.Errorf("expected 3 task times, got %d", len(ed.TaskTimes))
	}
	if ed.Data != "test data" {
		t.Errorf("unexpected data: %v", ed.Data)
	}
	if ed.RunCount != 0 {
		t.Errorf("unexpected runCount: %d", ed.RunCount)
	}
}
func TestOnceSaveValidation(t *testing.T) {
	_, err := prepareSave(List, "t[:]x", nil, nil, 0)
	if err != schedule.ErrExecuteTime {
		t.Fatalf("空计划未被拒绝: %v", err)
	}
}
