package protobuf

import (
	"testing"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

func TestCodec(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatalf("moelua.New: %v", err)
	}
	defer s.Close()
	for name, load := range map[string]moelua.GoFunc{"protobuf": Load, "core": lualib.Core} {
		values, err := load(s, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Globals().SetString(name, values[0]); err != nil {
			t.Fatal(err)
		}
	}
	_, err = s.DoString(`
local pb = protobuf.compile({["frame.proto"] = [[
 syntax = "proto2";
 package fixture;
 message Header { required string key = 1; required string value = 2; }
 message Frame { required uint64 seq = 1; repeated Header headers = 2; optional bytes payload = 3; oneof choice { string text = 4; bool flag = 5; } }
 message Values { enum Mode { NONE = 0; ACTIVE = 1; } optional Mode mode = 1; repeated sint32 nums = 2 [packed=true]; map<string,uint64> totals = 3; map<uint64,Header> by_u64 = 4; map<bool,bytes> by_bool = 5; optional float f32 = 6; optional double f64 = 7; }
]]}, "frame.proto")
local binary = string.char(0, 255, 128)
  local raw = pb.encode("fixture.Frame", {seq=150, headers={{key="type", value="event"}}, payload=binary})
  assert(core.base64.encode(raw) == "CJYBEg0KBHR5cGUSBWV2ZW50GgMA/4A=")
  local value = pb.decode("fixture.Frame", raw .. string.char(32,1))
  assert(value.seq == 150 and value.headers[1].value == "event" and value.payload == binary)
  assert(not pcall(pb.decode, "fixture.Frame", string.char(8)))
  assert(not pcall(pb.encode, "fixture.Frame", {headers={}}))
  assert(not pcall(pb.encode, "fixture.Frame", {seq=-1}))
  local big = pb.decode("fixture.Frame", pb.encode("fixture.Frame", {seq="18446744073709551615"}))
  assert(big.seq == "18446744073709551615")
  assert(not pcall(pb.encode, "fixture.Frame", {seq=1, text="x", flag=false}))
  local wire = pb.encode("fixture.Values", {
    mode="ACTIVE",
    nums={-1000,0,1000},
    totals={big="18446744073709551615"},
    by_u64={[string.format("%u", math.mininteger)]={key=string.rep("x", 20), value=string.rep("y", 20)}},
    by_bool={[true]=binary},
    f32=1.5,
    f64=42,
  })
  collectgarbage("param", "pause", 100)
  collectgarbage("param", "stepsize", 1)
  collectgarbage("collect")
  local vals = pb.decode("fixture.Values", wire)
  collectgarbage("collect")
  assert(vals.mode == 1 and vals.nums[1] == -1000 and vals.nums[3] == 1000 and vals.totals.big == "18446744073709551615")
  local h = vals.by_u64[string.format("%u", math.mininteger)]
  assert(h and h.key == string.rep("x", 20) and h.value == string.rep("y", 20), "lost uint64 key")
  assert(vals.by_bool[true] == binary and vals.f32 == 1.5 and vals.f64 == 42.0)
  assert(not pcall(pb.encode, "fixture.Values", {f64="1.5"}))
`)
	if err != nil {
		t.Fatal(err)
	}
}
