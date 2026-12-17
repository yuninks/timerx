package oncestore

import "errors"

var (
	ErrRunCount   = errors.New("run count error")
	ErrDelayTime  = errors.New("delay time error")
	ErrTaskExists = errors.New("task already exists")
)
