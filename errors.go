package gos

import "errors"

// ErrClosed 表示池已关闭，不再接受新任务。
var ErrClosed = errors.New("gos: pool closed")
