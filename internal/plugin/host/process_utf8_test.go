package host

import (
	"testing"
	"unicode/utf8"
)

func TestSplitCompleteUTF8PreservesSplitMultiByteRunes(t *testing.T) {
	// "你好世界" = 12 bytes (4 x 3-byte UTF-8 runes). Split right in the middle of the 3rd rune!
	full := []byte("你好世界")
	part1, rem := splitCompleteUTF8(full[:7]) // 2 complete runes (6 bytes) + 1 leading byte
	if string(part1) != "你好" {
		t.Fatalf("expected complete prefix 你好, got %q", string(part1))
	}
	if len(rem) != 1 {
		t.Fatalf("expected 1 trailing carry byte, got %d", len(rem))
	}
	merged := append(append([]byte(nil), rem...), full[7:]...)
	part2, rem2 := splitCompleteUTF8(merged)
	if string(part2) != "世界" || len(rem2) != 0 {
		t.Fatalf("expected resumed 世界 with 0 remainder, got %q rem=%d", string(part2), len(rem2))
	}
	if !utf8.Valid(part1) || !utf8.Valid(part2) {
		t.Fatal("parts must be valid UTF-8")
	}
}
