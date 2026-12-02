package hostio

import (
	"fmt"
	"slices"
	"time"

	"github.com/yuchanns/spacenet/runtime"
)

type table = map[any]any

func arg[T any](args []any, i int) T {
	var zero T
	if i >= len(args) {
		return zero
	}
	v, _ := args[i].(T)
	return v
}

func field[T any](t table, key string) T {
	v, _ := t[key].(T)
	return v
}

// list reads a Lua sequence of strings.
func list(t table, key string) []string {
	seq, _ := t[key].(table)
	var out []string
	for i := int64(1); ; i++ {
		v, ok := seq[i].(string)
		if !ok {
			return out
		}
		out = append(out, v)
	}
}

// pairs reads a Lua table of string keys and values, sorted by key.
func pairs(t table, key string) [][2]string {
	m, _ := t[key].(table)
	var out [][2]string
	for k, v := range m {
		out = append(out, [2]string{fmt.Sprint(k), fmt.Sprint(v)})
	}
	slices.SortFunc(out, func(a, b [2]string) int {
		if a[0] < b[0] {
			return -1
		}
		if a[0] > b[0] {
			return 1
		}
		return 0
	})
	return out
}

func timeoutDuration(ms int64) (time.Duration, error) {
	if ms < 0 || ms > runtime.MaxTimerDelay.Milliseconds() {
		return 0, coded(CodeInvalidArgument, runtime.ErrInvalidTimerDelay)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
