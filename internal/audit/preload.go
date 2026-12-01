package audit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

const maxAuditDepth = 64

func newPreload(logger *slog.Logger) moelua.GoFunc {
	return func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		var cached *Audit
		resolve := func(st *moelua.State) *Audit {
			if cached != nil {
				return cached
			}
			actor, err := runtime.ActorFromState(st)
			if err != nil {
				return nil
			}
			a, ok := From(actor.Node())
			if !ok {
				return nil
			}
			cached = a
			return a
		}

		publishFn := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
			name := ""
			if v := lualib.Arg(args, 0); v.IsString() {
				name, _ = st.ToString(v)
			}
			ev := Event{Name: name}

			if v := lualib.Arg(args, 1); !v.IsNil() && !lualib.IsNull(st, v) {
				ctxVal, err := luaToGo(st, v, 0)
				if err != nil {
					return moelua.Nil(), err
				}
				ev.Context, _ = ctxVal.(map[string]any)
			}
			if v := lualib.Arg(args, 2); !v.IsNil() && !lualib.IsNull(st, v) {
				payloadVal, err := luaToGo(st, v, 0)
				if err != nil {
					return moelua.Nil(), err
				}
				ev.Payload = payloadVal
			}
			if v := lualib.Arg(args, 3); !v.IsNil() {
				if ts, err := lualib.ArgInt(args, 3); err == nil {
					ev.OccurredAtMs = ts
				}
			}
			if v := lualib.Arg(args, 4); v.IsTable() {
				tbl := st.TableOf(v)
				e := &Error{}
				if kv := tbl.GetString("kind"); kv.IsString() {
					e.Kind, _ = st.ToString(kv)
				}
				if mv := tbl.GetString("message"); mv.IsString() {
					e.Message, _ = st.ToString(mv)
				}
				ev.Error = e
			}

			if a := resolve(st); a != nil {
				a.Publish(ev)
			}
			return moelua.Nil(), nil
		}

		logFn := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
			lvlName := ""
			if v := lualib.Arg(args, 0); v.IsString() {
				lvlName, _ = st.ToString(v)
			}
			pub := ""
			if v := lualib.Arg(args, 1); v.IsString() {
				pub, _ = st.ToString(v)
			}
			src := formatSource(st, lualib.Arg(args, 2), lualib.Arg(args, 3))
			msg, err := valueToString(st, lualib.Arg(args, 4))
			if err != nil {
				return moelua.Nil(), err
			}
			lvl := level(lvlName)
			if a := resolve(st); a != nil {
				a.Log(lvl, pub, msg, src)
			} else if logger != nil {
				logger.Log(context.Background(), lvl, msg, "publisher", pub, "source", src)
			}
			return moelua.Nil(), nil
		}

		printFn := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
			pub := ""
			if v := lualib.Arg(args, 0); v.IsString() {
				pub, _ = st.ToString(v)
			}
			src := formatSource(st, lualib.Arg(args, 1), lualib.Arg(args, 2))
			var sb strings.Builder
			for i := 3; i < len(args); i++ {
				if i > 3 {
					sb.WriteByte('\t')
				}
				part, err := valueToString(st, args[i])
				if err != nil {
					return moelua.Nil(), err
				}
				sb.WriteString(part)
			}
			msg := sb.String()
			if a := resolve(st); a != nil {
				a.Log(slog.LevelInfo, pub, msg, src)
			} else if logger != nil {
				logger.Log(context.Background(), slog.LevelInfo, msg, "publisher", pub, "source", src)
			}
			return moelua.Nil(), nil
		}

		module, err := lualib.Namespace(s, map[string]any{
			"publish": moelua.GoFunc1(publishFn),
			"log":     moelua.GoFunc1(logFn),
			"print":   moelua.GoFunc1(printFn),
		})
		if err != nil {
			return nil, err
		}
		return []moelua.Value{module}, nil
	}
}

func valueToString(s *moelua.State, v moelua.Value) (string, error) {
	if v.IsString() {
		str, _ := s.ToString(v)
		return str, nil
	}
	return s.Raw().ToStringValue(v)
}

func formatSource(s *moelua.State, srcVal, lineVal moelua.Value) string {
	src := ""
	if srcVal.IsString() {
		src, _ = s.ToString(srcVal)
	}
	if src == "" {
		return ""
	}
	var line int64
	if lineVal.IsInt() {
		line = lineVal.Int()
	} else if lineVal.IsFloat() {
		line = int64(lineVal.Float())
	}
	return src + ":" + strconv.FormatInt(line, 10)
}

// luaToGo converts a Lua value directly into JSON-shaped Go values matching
// bcn.json.encode / decodeAuditJSON semantics: array-marked tables and 1..n
// sequences become []any, other tables become map[string]any, integers keep
// int64 precision, and bcn.json.null becomes nil.
func luaToGo(s *moelua.State, v moelua.Value, depth int) (any, error) {
	if depth > maxAuditDepth {
		return nil, errors.New("bcn.audit.publish: nesting too deep")
	}
	switch {
	case v.IsNil(), lualib.IsNull(s, v):
		return nil, nil
	case v.IsBool():
		return v.IsTrue(), nil
	case v.IsInt():
		return v.Int(), nil
	case v.IsFloat():
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("bcn.audit.publish: %v is not a JSON number", f)
		}
		return f, nil
	case v.IsString():
		str, _ := s.ToString(v)
		return str, nil
	case v.IsTable():
		return luaTableToGo(s, s.TableOf(v), depth)
	}
	return nil, fmt.Errorf("bcn.audit.publish: cannot encode a %s", v.TypeName())
}

func luaTableToGo(s *moelua.State, tbl *moelua.Table, depth int) (any, error) {
	n := tbl.Len()
	if lualib.IsArray(s, tbl) {
		list := make([]any, n)
		for i := int64(1); i <= n; i++ {
			item, err := luaToGo(s, tbl.GetInt(i), depth+1)
			if err != nil {
				return nil, err
			}
			list[i-1] = item
		}
		return list, nil
	}
	count := 0
	sequence := n > 0
	err := tbl.ForEach(func(k, _ moelua.Value) error {
		count++
		switch {
		case k.IsString():
			sequence = false
		case k.IsInt():
			if sequence {
				idx := k.Int()
				if idx < 1 || idx > n {
					sequence = false
				}
			}
		default:
			return fmt.Errorf("bcn.audit.publish: cannot use a %s as an object key", k.TypeName())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if sequence && int64(count) == n {
		list := make([]any, n)
		for i := int64(1); i <= n; i++ {
			item, err := luaToGo(s, tbl.GetInt(i), depth+1)
			if err != nil {
				return nil, err
			}
			list[i-1] = item
		}
		return list, nil
	}
	obj := make(map[string]any, count)
	err = tbl.ForEach(func(k, val moelua.Value) error {
		var key string
		if k.IsString() {
			key, _ = s.ToString(k)
		} else {
			key = strconv.FormatInt(k.Int(), 10)
		}
		item, err := luaToGo(s, val, depth+1)
		if err != nil {
			return err
		}
		obj[key] = item
		return nil
	})
	if err != nil {
		return nil, err
	}
	return obj, nil
}
