package lualib

import (
	"bytes"
	"compress/zlib"
	"errors"
	"io"
	"strings"

	"github.com/yuchanns/moelua"
)

// MemoryLimit caps the memory a plugin instance's Lua VM may hold. No single value
// handed to a VM can be larger, so it also bounds what decompression produces.
const MemoryLimit = 64 << 20

func zlibFields() map[string]any {
	return map[string]any{
		"compress":   moelua.GoFunc1(zlibCompress),
		"decompress": moelua.GoFunc1(zlibDecompress),
	}
}

// zlibCompress(data [, level]) uses zlib.DefaultCompression unless level (-2..9) is given.
func zlibCompress(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	data, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	level := int64(zlib.DefaultCompression)
	if !Arg(args, 1).IsNil() {
		if level, err = ArgInt(args, 1); err != nil {
			return moelua.Nil(), err
		}
	}
	var buf bytes.Buffer
	w, err := zlib.NewWriterLevel(&buf, int(level))
	if err != nil {
		return moelua.Nil(), err
	}
	if _, err := io.WriteString(w, data); err != nil {
		return moelua.Nil(), err
	}
	if err := w.Close(); err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(buf.String())
}

func zlibDecompress(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	data, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	r, err := zlib.NewReader(strings.NewReader(data))
	if err != nil {
		return moelua.Nil(), err
	}
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, io.LimitReader(r, MemoryLimit+1)); err != nil {
		return moelua.Nil(), err
	}
	if buf.Len() > MemoryLimit {
		return moelua.Nil(), errors.New("bcn.zlib.decompress: output exceeds the plugin memory limit")
	}
	if err := r.Close(); err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(buf.String())
}
