package host

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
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

func TestUTF8PipeStreamCancelPreservesBytesAndOwnership(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	stream := newUTF8PipeStream(r)
	defer stream.Close()

	// 1. Cancel a blocked readLine before the newline arrives; partial bytes must remain intact.
	if _, err := w.Write([]byte("partial-")); err != nil {
		t.Fatal(err)
	}
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1, err := stream.acquireRead(ctx1, "readLine")
	if err != nil {
		t.Fatalf("acquireRead 1: %v", err)
	}
	_, ok, rerr := stream.readLine(ctx1, 1024)
	stream.releaseRead(done1)
	if !errors.Is(rerr, context.DeadlineExceeded) || ok {
		t.Fatalf("expected deadline exceeded on canceled readLine, got ok=%v err=%v", ok, rerr)
	}

	// 2. Finish writing the line; next readLine must immediately acquire ownership and return the complete line.
	if _, err := w.Write([]byte("rest\nnext-chunk")); err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	done2, err := stream.acquireRead(ctx2, "readLine")
	if err != nil {
		t.Fatalf("acquireRead 2: %v", err)
	}
	line, ok, rerr := stream.readLine(ctx2, 1024)
	stream.releaseRead(done2)
	if rerr != nil || !ok || line != "partial-rest" {
		t.Fatalf("expected intact 'partial-rest', got line=%q ok=%v err=%v", line, ok, rerr)
	}

	// 3. Cancel readChunk on empty stream, then read the trailing chunk intact.
	done3, err := stream.acquireRead(ctx2, "readStdout")
	if err != nil {
		t.Fatalf("acquireRead 3: %v", err)
	}
	chunk, ok, rerr := stream.readChunk(ctx2)
	stream.releaseRead(done3)
	if rerr != nil || !ok || chunk != "next-chunk" {
		t.Fatalf("expected intact 'next-chunk', got chunk=%q ok=%v err=%v", chunk, ok, rerr)
	}

	ctx4, cancel4 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel4()
	done4, err := stream.acquireRead(ctx4, "readStdout")
	if err != nil {
		t.Fatalf("acquireRead 4: %v", err)
	}
	_, ok, rerr = stream.readChunk(ctx4)
	stream.releaseRead(done4)
	if !errors.Is(rerr, context.DeadlineExceeded) || ok {
		t.Fatalf("expected deadline exceeded on canceled readChunk, got ok=%v err=%v", ok, rerr)
	}

	if _, err := w.Write([]byte("after-cancel")); err != nil {
		t.Fatal(err)
	}
	done5, err := stream.acquireRead(ctx2, "readStdout")
	if err != nil {
		t.Fatalf("acquireRead 5: %v", err)
	}
	chunk2, ok, rerr := stream.readChunk(ctx2)
	stream.releaseRead(done5)
	if rerr != nil || !ok || chunk2 != "after-cancel" {
		t.Fatalf("expected intact 'after-cancel', got chunk=%q ok=%v err=%v", chunk2, ok, rerr)
	}
}
