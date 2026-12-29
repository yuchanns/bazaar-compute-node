package audit

import (
	"io"
	"log/slog"
	"testing"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

func newBenchLuaState(b *testing.B) (*moelua.State, moelua.Value, moelua.Value) {
	b.Helper()
	s, err := moelua.New()
	if err != nil {
		b.Fatalf("moelua.New: %v", err)
	}
	b.Cleanup(func() { s.Close() })
	coreVals, err := lualib.Core(s, nil)
	if err != nil {
		b.Fatalf("Core: %v", err)
	}
	if err := s.Globals().SetString("core", coreVals[0]); err != nil {
		b.Fatalf("set core: %v", err)
	}
	vals, err := s.DoString(`
		local ctx = {
			agent_id = "agent-1",
			channel = "telegram",
			connection = "tg-main",
			harness = "codex",
			thread_id = "0194e1c0-0000-7000-8000-000000000001",
			session_id = "sess-1234",
			turn_id = "turn-5678",
		}
		local payload = {
			type = "tool_call",
			call_id = "call-999",
			occurred_at_ms = 1764600000123,
			seq = 9007199254740993,
			args = { path = "/workspace/file.go", lines = { 10, 20, 30 }, empty = core.json.array(), meta = {} },
			error = core.json.null,
		}
		return ctx, payload
	`)
	if err != nil {
		b.Fatalf("DoString: %v", err)
	}
	pins, err := s.PinAll(vals[0], vals[1])
	if err != nil {
		b.Fatalf("PinAll: %v", err)
	}
	b.Cleanup(func() {
		for _, p := range pins {
			p.Release()
		}
	})
	return s, vals[0], vals[1]
}

// BenchmarkAuditPublish compares the full end-to-end Lua->Go->JSON audit serialization cost
// across the three designs discussed in PR #226:
//  1. DirectToGo (current): lualib.ToGo -> audit.Event -> json.Marshal
//  2. RoundtripMarshalUnmarshal (2416d895): lualib.MarshalJSON -> UnmarshalJSONAny -> json.Marshal
//  3. LegacyLuaEncodePackDecode (pre-#226): Lua json.encode -> PackGoValues -> UnpackGoValues -> UnmarshalJSONAny -> json.Marshal
func BenchmarkAuditPublish(b *testing.B) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	tm := runtime.NewTimerManager(nil)
	b.Cleanup(tm.Close)
	svc := &service{logger: discard, runID: "bench-run", timer: tm}

	b.Run("DirectToGo", func(b *testing.B) {
		s, ctxVal, payloadVal := newBenchLuaState(b)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			c, err := lualib.ToGo(s, ctxVal)
			if err != nil {
				b.Fatal(err)
			}
			p, err := lualib.ToGo(s, payloadVal)
			if err != nil {
				b.Fatal(err)
			}
			ctxMap, _ := c.(map[string]any)
			svc.publish(nil, Event{Name: "harness.tool_call", Context: ctxMap, Payload: p, OccurredAtMs: 1764600000123})
		}
	})

	b.Run("RoundtripMarshalUnmarshal", func(b *testing.B) {
		s, ctxVal, payloadVal := newBenchLuaState(b)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rawCtx, err := lualib.MarshalJSON(s, ctxVal)
			if err != nil {
				b.Fatal(err)
			}
			c, err := lualib.UnmarshalJSONAny(rawCtx)
			if err != nil {
				b.Fatal(err)
			}
			rawPayload, err := lualib.MarshalJSON(s, payloadVal)
			if err != nil {
				b.Fatal(err)
			}
			p, err := lualib.UnmarshalJSONAny(rawPayload)
			if err != nil {
				b.Fatal(err)
			}
			ctxMap, _ := c.(map[string]any)
			svc.publish(nil, Event{Name: "harness.tool_call", Context: ctxMap, Payload: p, OccurredAtMs: 1764600000123})
		}
	})

	b.Run("LegacyLuaEncodePackDecode", func(b *testing.B) {
		s, ctxVal, payloadVal := newBenchLuaState(b)
		encFn := s.Globals().GetString("core")
		jsonTbl := s.TableOf(encFn).GetString("json")
		encode := s.TableOf(jsonTbl).GetString("encode")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cRes, err := s.Call(encode, ctxVal)
			if err != nil {
				b.Fatal(err)
			}
			cStr, _ := s.ToString(cRes[0])
			pRes, err := s.Call(encode, payloadVal)
			if err != nil {
				b.Fatal(err)
			}
			pStr, _ := s.ToString(pRes[0])
			packed, err := runtime.PackGoValues("publish_json", "harness.tool_call", cStr, pStr, int64(1764600000123), nil)
			if err != nil {
				b.Fatal(err)
			}
			unpacked, err := runtime.UnpackGoValues(packed)
			if err != nil {
				b.Fatal(err)
			}
			c, err := lualib.UnmarshalJSONAny([]byte(unpacked[2].(string)))
			if err != nil {
				b.Fatal(err)
			}
			p, err := lualib.UnmarshalJSONAny([]byte(unpacked[3].(string)))
			if err != nil {
				b.Fatal(err)
			}
			ctxMap, _ := c.(map[string]any)
			svc.publish(nil, Event{Name: "harness.tool_call", Context: ctxMap, Payload: p, OccurredAtMs: 1764600000123})
		}
	})
}
