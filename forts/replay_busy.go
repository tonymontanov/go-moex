package forts

import "errors"

// ErrReplayBusy означает конкурирующую пару. Соединения ещё не открывались.
var ErrReplayBusy = errors.New("уже выполняется двойной Replay")
