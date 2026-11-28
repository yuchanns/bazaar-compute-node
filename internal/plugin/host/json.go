package host

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/moelua/vm"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

const (
	maxJSONDepth       = 64
	maxPoolJSONBytes   = 64 << 10
	maxJSONEncodeBytes = 32 << 20
)

var jsonBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

// RawJSON is a pre-encoded UTF-8 JSON payload that implements luatask.LuaMarshaler by
// decoding directly into MoeLua values without an intermediate Go map/slice tree.
type RawJSON []byte

// MarshalLua decodes r directly into a Lua Value owned by s.
func (r RawJSON) MarshalLua(s *moelua.State) (moelua.Value, error) {
	if len(r) == 0 {
		return moelua.Nil(), nil
	}
	return luaJSONDecode(s, string(r))
}

// NewJSONNamespace exposes bazaar.json.{encode, decode, array, null} using a
// lua-cjson-style zero-intermediate-DOM encoder and recursive-descent decoder
// directly between MoeLua values and JSON byte streams.
func NewJSONNamespace(s *moelua.State) map[string]any {
	nullVal, _ := luatask.NullValue(s)
	return map[string]any{
		"null": nullVal,
		"encode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			return luaJSONEncode(s, luatask.Arg(args, 0))
		}),
		"decode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			str, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), fmt.Errorf("bazaar.json.decode: %w", err)
			}
			return luaJSONDecode(s, str)
		}),
		"array": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			v := luatask.Arg(args, 0)
			var tbl *moelua.Table
			if v.IsNil() {
				var err error
				tbl, err = s.TryNewTable(0, 0)
				if err != nil {
					return moelua.Nil(), err
				}
			} else if v.IsTable() {
				tbl = s.TableOf(v)
			} else {
				return moelua.Nil(), errors.New("bazaar.json.array: optional argument must be a table")
			}
			pin := s.Pin(tbl.Value())
			defer pin.Release()
			if err := luatask.MarkArray(s, tbl); err != nil {
				return moelua.Nil(), err
			}
			return tbl.Value(), nil
		}),
	}
}

// ---------- Direct Lua -> JSON Encoder (lua-cjson json_append_data style) ----------

type jsonEncoder struct {
	s              *moelua.State
	vs             *vm.State
	arrayMTRaw     *vm.Table
	nullMTRaw      *vm.Table
	checkedArrayMT bool
	checkedNullMT  bool
	buf            []byte
	visited        []uint64
}

func (e *jsonEncoder) isArrayMarked(tbl *vm.Table) bool {
	mt := tbl.Metatable(e.vs)
	if mt == nil {
		return false
	}
	if !e.checkedArrayMT {
		e.checkedArrayMT = true
		if m := e.s.GetMetatableByName(luatask.ArrayMetatableName); m != nil {
			e.arrayMTRaw = m.Raw()
		}
	}
	return e.arrayMTRaw != nil && mt == e.arrayMTRaw
}

func (e *jsonEncoder) isNullUserdata(v moelua.Value) bool {
	mt := e.vs.GetMetatableOf(v)
	if mt == nil {
		return false
	}
	if !e.checkedNullMT {
		e.checkedNullMT = true
		if m := e.s.GetMetatableByName(luatask.NullMetatableName); m != nil {
			e.nullMTRaw = m.Raw()
		}
	}
	return e.nullMTRaw != nil && mt == e.nullMTRaw
}

func luaJSONEncode(s *moelua.State, v moelua.Value) (moelua.Value, error) {
	vs := s.Raw()
	if vs == nil {
		return moelua.Nil(), moelua.ErrStateClosed
	}

	bp := jsonBufPool.Get().(*[]byte)
	var visitedBuf [16]uint64
	enc := jsonEncoder{
		s:       s,
		vs:      vs,
		buf:     (*bp)[:0],
		visited: visitedBuf[:0],
	}

	err := enc.appendValue(v, 0)
	if err != nil {
		if cap(enc.buf) <= maxPoolJSONBytes {
			*bp = enc.buf[:0]
			jsonBufPool.Put(bp)
		}
		return moelua.Nil(), fmt.Errorf("bazaar.json.encode: %w", err)
	}

	// Copy serialized bytes out before returning the pooled buffer and before
	// allocating inside MoeLua's Arena.
	outStr := string(enc.buf)
	if cap(enc.buf) <= maxPoolJSONBytes {
		*bp = enc.buf[:0]
		jsonBufPool.Put(bp)
	}
	return s.TryString(outStr)
}

func (e *jsonEncoder) appendValue(v moelua.Value, depth int) error {
	if depth > maxJSONDepth {
		return errors.New("value nesting exceeds maximum depth")
	}
	if len(e.buf) > maxJSONEncodeBytes {
		return errors.New("encoded JSON exceeds maximum size limit")
	}
	switch {
	case v.IsNil():
		e.buf = append(e.buf, "null"...)
		return nil
	case v.IsBool():
		if v.IsTrue() {
			e.buf = append(e.buf, "true"...)
		} else {
			e.buf = append(e.buf, "false"...)
		}
		return nil
	case v.IsInt():
		e.buf = strconv.AppendInt(e.buf, v.Int(), 10)
		return nil
	case v.IsFloat():
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("unsupported non-finite number %v", f)
		}
		e.buf = strconv.AppendFloat(e.buf, f, 'g', -1, 64)
		return nil
	case v.IsString():
		ls := e.vs.AsString(v)
		if ls == nil {
			e.buf = append(e.buf, `""`...)
			return nil
		}
		e.appendString(ls.Str())
		return nil
	case v.IsTable():
		tbl := e.vs.AsTable(v)
		if tbl == nil {
			return errors.New("invalid table value")
		}
		return e.appendTable(v, tbl, depth)
	case v.IsUserdata():
		if e.isNullUserdata(v) {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		return fmt.Errorf("cannot encode userdata (%s)", e.s.FormatValue(v))
	default:
		return fmt.Errorf("cannot encode value (%s)", e.s.FormatValue(v))
	}
}

func (e *jsonEncoder) appendTable(v moelua.Value, tbl *vm.Table, depth int) error {
	ref := uint64(v.Ref())
	if slices.Contains(e.visited, ref) {
		return errors.New("cyclic table cannot be encoded")
	}
	e.visited = append(e.visited, ref)
	defer func() {
		e.visited = e.visited[:len(e.visited)-1]
	}()

	// Peek first entry directly without allocating any intermediate key/value slice.
	k, val, err := tbl.Next(e.vs, vm.NilValue())
	if err != nil {
		return err
	}
	if k.IsNil() {
		if e.isArrayMarked(tbl) {
			e.buf = append(e.buf, "[]"...)
		} else {
			e.buf = append(e.buf, "{}"...)
		}
		return nil
	}

	// Fast path for regular JSON objects: if the first key is not a positive integer,
	// stream directly as a JSON object in a single Next() pass with zero allocations.
	firstIdx, firstIsPosInt := positiveIntKey(k)
	if !firstIsPosInt {
		return e.appendObjectFrom(tbl, k, val, depth)
	}

	// Classify whether all keys form a dense 1..count sequence (lua-cjson array check).
	var count int64 = 1
	maxIdx := firstIdx
	allSeqInt := true
	curK := k
	for {
		nk, _, nerr := tbl.Next(e.vs, curK)
		if nerr != nil {
			return nerr
		}
		if nk.IsNil() {
			break
		}
		idx, ok := positiveIntKey(nk)
		if !ok {
			allSeqInt = false
			break
		}
		count++
		if idx > maxIdx {
			maxIdx = idx
		}
		curK = nk
	}

	if allSeqInt && maxIdx == count {
		e.buf = append(e.buf, '[')
		for i := int64(1); i <= count; i++ {
			if i > 1 {
				e.buf = append(e.buf, ',')
			}
			elem := tbl.RawGetInt(e.vs, i)
			if err := e.appendValue(elem, depth+1); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
		return nil
	}

	// Sparse or mixed numeric/string table: emit as JSON object starting from the first entry.
	return e.appendObjectFrom(tbl, k, val, depth)
}

func (e *jsonEncoder) appendObjectFrom(tbl *vm.Table, k, val moelua.Value, depth int) error {
	e.buf = append(e.buf, '{')
	first := true
	for {
		if !first {
			e.buf = append(e.buf, ',')
		}
		first = false

		if err := e.appendObjectKey(k); err != nil {
			return err
		}
		e.buf = append(e.buf, ':')
		if err := e.appendValue(val, depth+1); err != nil {
			return err
		}

		var err error
		k, val, err = tbl.Next(e.vs, k)
		if err != nil {
			return err
		}
		if k.IsNil() {
			break
		}
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *jsonEncoder) appendObjectKey(k moelua.Value) error {
	switch {
	case k.IsString():
		ls := e.vs.AsString(k)
		if ls == nil {
			e.buf = append(e.buf, `""`...)
		} else {
			e.appendString(ls.Str())
		}
		return nil
	case k.IsInt():
		e.buf = append(e.buf, '"')
		e.buf = strconv.AppendInt(e.buf, k.Int(), 10)
		e.buf = append(e.buf, '"')
		return nil
	case k.IsFloat():
		f := k.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("unsupported non-finite key %v", f)
		}
		e.buf = append(e.buf, '"')
		e.buf = strconv.AppendFloat(e.buf, f, 'g', -1, 64)
		e.buf = append(e.buf, '"')
		return nil
	default:
		e.appendString(e.s.FormatValue(k))
		return nil
	}
}

func positiveIntKey(k moelua.Value) (int64, bool) {
	if k.IsInt() {
		idx := k.Int()
		return idx, idx >= 1
	}
	if k.IsFloat() {
		f := k.Float()
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= 1 && f < 0x1p63 {
			return int64(f), true
		}
	}
	return 0, false
}

const hexLower = "0123456789abcdef"

// safeJSONByte marks ASCII bytes that require no JSON escaping (true = copy verbatim).
var safeJSONByte = [256]bool{
	0x20: true, 0x21: true, /* 0x22 '"' false */ 0x23: true, 0x24: true, 0x25: true, 0x26: true, 0x27: true,
	0x28: true, 0x29: true, 0x2a: true, 0x2b: true, 0x2c: true, 0x2d: true, 0x2e: true, 0x2f: true,
	0x30: true, 0x31: true, 0x32: true, 0x33: true, 0x34: true, 0x35: true, 0x36: true, 0x37: true,
	0x38: true, 0x39: true, 0x3a: true, 0x3b: true, 0x3c: true, 0x3d: true, 0x3e: true, 0x3f: true,
	0x40: true, 0x41: true, 0x42: true, 0x43: true, 0x44: true, 0x45: true, 0x46: true, 0x47: true,
	0x48: true, 0x49: true, 0x4a: true, 0x4b: true, 0x4c: true, 0x4d: true, 0x4e: true, 0x4f: true,
	0x50: true, 0x51: true, 0x52: true, 0x53: true, 0x54: true, 0x55: true, 0x56: true, 0x57: true,
	0x58: true, 0x59: true, 0x5a: true, 0x5b: true, /* 0x5c '\\' false */ 0x5d: true, 0x5e: true, 0x5f: true,
	0x60: true, 0x61: true, 0x62: true, 0x63: true, 0x64: true, 0x65: true, 0x66: true, 0x67: true,
	0x68: true, 0x69: true, 0x6a: true, 0x6b: true, 0x6c: true, 0x6d: true, 0x6e: true, 0x6f: true,
	0x70: true, 0x71: true, 0x72: true, 0x73: true, 0x74: true, 0x75: true, 0x76: true, 0x77: true,
	0x78: true, 0x79: true, 0x7a: true, 0x7b: true, 0x7c: true, 0x7d: true, 0x7e: true, 0x7f: true,
}

func (e *jsonEncoder) appendString(s string) {
	e.buf = append(e.buf, '"')
	start := 0
	n := len(s)
	for i := 0; i < n; {
		b := s[i]
		if safeJSONByte[b] {
			i++
			continue
		}
		if b >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(s[i:])
			if r != utf8.RuneError || size != 1 {
				i += size
				continue
			}
			// Replace invalid UTF-8 byte with \ufffd so output is always valid UTF-8 JSON.
			if start < i {
				e.buf = append(e.buf, s[start:i]...)
			}
			e.buf = append(e.buf, `\ufffd`...)
			i++
			start = i
			continue
		}
		if start < i {
			e.buf = append(e.buf, s[start:i]...)
		}
		switch b {
		case '"':
			e.buf = append(e.buf, '\\', '"')
		case '\\':
			e.buf = append(e.buf, '\\', '\\')
		case '\b':
			e.buf = append(e.buf, '\\', 'b')
		case '\f':
			e.buf = append(e.buf, '\\', 'f')
		case '\n':
			e.buf = append(e.buf, '\\', 'n')
		case '\r':
			e.buf = append(e.buf, '\\', 'r')
		case '\t':
			e.buf = append(e.buf, '\\', 't')
		default:
			e.buf = append(e.buf, '\\', 'u', '0', '0', hexLower[b>>4], hexLower[b&0x0f])
		}
		i++
		start = i
	}
	if start < n {
		e.buf = append(e.buf, s[start:]...)
	}
	e.buf = append(e.buf, '"')
}

// ---------- Direct JSON -> Lua Decoder (lua-cjson json_process_value style) ----------

type jsonDecoder struct {
	s          *moelua.State
	vs         *vm.State
	src        string
	pos        int
	nullVal    moelua.Value
	hasNull    bool
	arrayMTRaw *vm.Table
	scratch    []byte
}

func luaJSONDecode(s *moelua.State, src string) (moelua.Value, error) {
	vs := s.Raw()
	if vs == nil {
		return moelua.Nil(), moelua.ErrStateClosed
	}

	d := jsonDecoder{
		s:   s,
		vs:  vs,
		src: src,
	}
	d.skipWS()
	if d.pos >= len(d.src) {
		return moelua.Nil(), errors.New("bazaar.json.decode: unexpected end of JSON input")
	}

	val, err := d.parseValue(0)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("bazaar.json.decode: %w", err)
	}
	d.skipWS()
	if d.pos != len(d.src) {
		return moelua.Nil(), errors.New("bazaar.json.decode: unexpected trailing data after JSON value")
	}
	return val, nil
}

func (d *jsonDecoder) ensureNull() (moelua.Value, error) {
	if !d.hasNull {
		v, err := luatask.NullValue(d.s)
		if err != nil {
			return moelua.Nil(), err
		}
		d.nullVal = v
		d.hasNull = true
	}
	return d.nullVal, nil
}

func (d *jsonDecoder) ensureArrayMT() (*vm.Table, error) {
	if d.arrayMTRaw == nil {
		mt, _, err := d.s.TryNewMetatable(luatask.ArrayMetatableName)
		if err != nil {
			return nil, err
		}
		d.arrayMTRaw = mt.Raw()
	}
	return d.arrayMTRaw, nil
}

func (d *jsonDecoder) skipWS() {
	s := d.src
	i := d.pos
	n := len(s)
	for i < n {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			d.pos = i
			return
		}
	}
	d.pos = i
}

func (d *jsonDecoder) parseValue(depth int) (moelua.Value, error) {
	if depth > maxJSONDepth {
		return moelua.Nil(), errors.New("JSON nesting exceeds maximum depth")
	}
	d.skipWS()
	if d.pos >= len(d.src) {
		return moelua.Nil(), errors.New("unexpected end of JSON input")
	}
	switch d.src[d.pos] {
	case '{':
		return d.parseObject(depth + 1)
	case '[':
		return d.parseArray(depth + 1)
	case '"':
		str, err := d.parseGoString()
		if err != nil {
			return moelua.Nil(), err
		}
		ls, err := d.vs.TryIntern(str)
		if err != nil {
			return moelua.Nil(), err
		}
		return vm.StringValue(ls), nil
	case 't':
		if d.pos+4 <= len(d.src) && d.src[d.pos:d.pos+4] == "true" {
			d.pos += 4
			return moelua.Bool(true), nil
		}
		return moelua.Nil(), d.syntaxError("invalid literal")
	case 'f':
		if d.pos+5 <= len(d.src) && d.src[d.pos:d.pos+5] == "false" {
			d.pos += 5
			return moelua.Bool(false), nil
		}
		return moelua.Nil(), d.syntaxError("invalid literal")
	case 'n':
		if d.pos+4 <= len(d.src) && d.src[d.pos:d.pos+4] == "null" {
			d.pos += 4
			return d.ensureNull()
		}
		return moelua.Nil(), d.syntaxError("invalid literal")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return d.parseNumber()
	default:
		return moelua.Nil(), d.syntaxError("unexpected character")
	}
}

func (d *jsonDecoder) parseObject(depth int) (moelua.Value, error) {
	d.pos++ // consume '{'
	d.skipWS()
	if d.pos >= len(d.src) {
		return moelua.Nil(), errors.New("unexpected end of JSON object")
	}
	if d.src[d.pos] == '}' {
		d.pos++
		tbl, err := d.vs.TryNewTable(0, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		return vm.TableValue(tbl), nil
	}

	tbl, err := d.vs.TryNewTable(0, 4)
	if err != nil {
		return moelua.Nil(), err
	}
	tblVal := vm.TableValue(tbl)
	tblRef := d.vs.Ref(tblVal)
	defer d.vs.Unref(tblRef)

	for {
		d.skipWS()
		if d.pos >= len(d.src) || d.src[d.pos] != '"' {
			return moelua.Nil(), d.syntaxError("expected string key in object")
		}
		keyStr, err := d.parseGoString()
		if err != nil {
			return moelua.Nil(), err
		}
		keyLS, err := d.vs.TryIntern(keyStr)
		if err != nil {
			return moelua.Nil(), err
		}
		keyRef := d.vs.Ref(vm.StringValue(keyLS))

		d.skipWS()
		if d.pos >= len(d.src) || d.src[d.pos] != ':' {
			d.vs.Unref(keyRef)
			return moelua.Nil(), d.syntaxError("expected ':' after object key")
		}
		d.pos++

		val, err := d.parseValue(depth)
		if err != nil {
			d.vs.Unref(keyRef)
			return moelua.Nil(), err
		}

		// Pin non-registry GC values across RawSetStr in case hash growth triggers GC.
		var valRef int
		if val.IsTable() || val.IsString() {
			valRef = d.vs.Ref(val)
		}
		tbl.RawSetStr(d.vs, keyLS, val)
		if valRef != 0 {
			d.vs.Unref(valRef)
		}
		d.vs.Unref(keyRef)
		if err := d.vs.ConsumeMemErr(); err != nil {
			return moelua.Nil(), err
		}

		d.skipWS()
		if d.pos >= len(d.src) {
			return moelua.Nil(), errors.New("unexpected end of JSON object")
		}
		switch d.src[d.pos] {
		case ',':
			d.pos++
		case '}':
			d.pos++
			return tblVal, nil
		default:
			return moelua.Nil(), d.syntaxError("expected ',' or '}' in object")
		}
	}
}

func (d *jsonDecoder) parseArray(depth int) (moelua.Value, error) {
	d.pos++ // consume '['
	d.skipWS()
	if d.pos >= len(d.src) {
		return moelua.Nil(), errors.New("unexpected end of JSON array")
	}
	arrayMT, err := d.ensureArrayMT()
	if err != nil {
		return moelua.Nil(), err
	}
	if d.src[d.pos] == ']' {
		d.pos++
		tbl, err := d.vs.TryNewTable(0, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		d.vs.SetMetatable(tbl, arrayMT)
		return vm.TableValue(tbl), nil
	}

	tbl, err := d.vs.TryNewTable(4, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	tblVal := vm.TableValue(tbl)
	tblRef := d.vs.Ref(tblVal)
	defer d.vs.Unref(tblRef)
	d.vs.SetMetatable(tbl, arrayMT)

	var idx int64 = 1
	for {
		val, err := d.parseValue(depth)
		if err != nil {
			return moelua.Nil(), err
		}

		var valRef int
		if val.IsTable() || val.IsString() {
			valRef = d.vs.Ref(val)
		}
		tbl.RawSetInt(d.vs, idx, val)
		if valRef != 0 {
			d.vs.Unref(valRef)
		}
		if err := d.vs.ConsumeMemErr(); err != nil {
			return moelua.Nil(), err
		}
		idx++

		d.skipWS()
		if d.pos >= len(d.src) {
			return moelua.Nil(), errors.New("unexpected end of JSON array")
		}
		switch d.src[d.pos] {
		case ',':
			d.pos++
		case ']':
			d.pos++
			return tblVal, nil
		default:
			return moelua.Nil(), d.syntaxError("expected ',' or ']' in array")
		}
	}
}

func (d *jsonDecoder) parseGoString() (string, error) {
	s := d.src
	n := len(s)
	start := d.pos + 1 // skip opening '"'
	i := start
	for i < n {
		c := s[i]
		if c == '"' {
			d.pos = i + 1
			return s[start:i], nil
		}
		if c == '\\' {
			return d.parseEscapedString(start, i)
		}
		if c < 0x20 {
			d.pos = i
			return "", d.syntaxError("invalid control character in string")
		}
		i++
	}
	return "", errors.New("unterminated JSON string")
}

func (d *jsonDecoder) parseEscapedString(start, firstEscape int) (string, error) {
	s := d.src
	n := len(s)
	buf := append(d.scratch[:0], s[start:firstEscape]...)
	i := firstEscape
	for i < n {
		c := s[i]
		if c == '"' {
			d.pos = i + 1
			d.scratch = buf[:0]
			return string(buf), nil
		}
		if c < 0x20 {
			d.pos = i
			return "", d.syntaxError("invalid control character in string")
		}
		if c != '\\' {
			chunkStart := i
			i++
			for i < n && s[i] != '"' && s[i] != '\\' && s[i] >= 0x20 {
				i++
			}
			buf = append(buf, s[chunkStart:i]...)
			continue
		}
		// Handle escape sequence.
		i++
		if i >= n {
			return "", errors.New("unterminated escape sequence in JSON string")
		}
		switch s[i] {
		case '"':
			buf = append(buf, '"')
			i++
		case '\\':
			buf = append(buf, '\\')
			i++
		case '/':
			buf = append(buf, '/')
			i++
		case 'b':
			buf = append(buf, '\b')
			i++
		case 'f':
			buf = append(buf, '\f')
			i++
		case 'n':
			buf = append(buf, '\n')
			i++
		case 'r':
			buf = append(buf, '\r')
			i++
		case 't':
			buf = append(buf, '\t')
			i++
		case 'u':
			r1, ok := parseHex4(s, i+1)
			if !ok {
				d.pos = i
				return "", d.syntaxError("invalid \\uXXXX escape")
			}
			i += 5
			if r1 >= 0xD800 && r1 <= 0xDBFF {
				// High surrogate: consume paired low surrogate if immediately present.
				if i+6 <= n && s[i] == '\\' && s[i+1] == 'u' {
					if r2, ok2 := parseHex4(s, i+2); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
						i += 6
						buf = utf8.AppendRune(buf, utf16.DecodeRune(r1, r2))
						continue
					}
				}
				buf = utf8.AppendRune(buf, utf8.RuneError)
			} else if r1 >= 0xDC00 && r1 <= 0xDFFF {
				// Lone low surrogate.
				buf = utf8.AppendRune(buf, utf8.RuneError)
			} else {
				buf = utf8.AppendRune(buf, r1)
			}
		default:
			d.pos = i
			return "", d.syntaxError("invalid escape character")
		}
	}
	return "", errors.New("unterminated JSON string")
}

func parseHex4(s string, pos int) (rune, bool) {
	if pos+4 > len(s) {
		return 0, false
	}
	var r rune
	for k := range 4 {
		c := s[pos+k]
		var nib rune
		switch {
		case c >= '0' && c <= '9':
			nib = rune(c - '0')
		case c >= 'a' && c <= 'f':
			nib = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			nib = rune(c-'A') + 10
		default:
			return 0, false
		}
		r = (r << 4) | nib
	}
	return r, true
}

func (d *jsonDecoder) parseNumber() (moelua.Value, error) {
	s := d.src
	n := len(s)
	start := d.pos
	i := start
	neg := false
	if s[i] == '-' {
		neg = true
		i++
		if i >= n {
			return moelua.Nil(), d.syntaxError("invalid number")
		}
	}

	intStart := i
	var fastVal int64
	if s[i] == '0' {
		i++
		if i < n && s[i] >= '0' && s[i] <= '9' {
			d.pos = i
			return moelua.Nil(), d.syntaxError("leading zero in number")
		}
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < n && s[i] >= '0' && s[i] <= '9' {
			if i-intStart < 18 {
				fastVal = fastVal*10 + int64(s[i]-'0')
			}
			i++
		}
	} else {
		d.pos = i
		return moelua.Nil(), d.syntaxError("invalid number")
	}
	digits := i - intStart

	isFloat := false
	if i < n && s[i] == '.' {
		isFloat = true
		i++
		if i >= n || s[i] < '0' || s[i] > '9' {
			d.pos = i
			return moelua.Nil(), d.syntaxError("invalid fractional number")
		}
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		isFloat = true
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if i >= n || s[i] < '0' || s[i] > '9' {
			d.pos = i
			return moelua.Nil(), d.syntaxError("invalid exponent in number")
		}
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}

	d.pos = i
	if !isFloat {
		if digits <= 18 {
			if neg {
				return moelua.Int(-fastVal), nil
			}
			return moelua.Int(fastVal), nil
		}
		numStr := s[start:i]
		if iv, err := strconv.ParseInt(numStr, 10, 64); err == nil {
			return moelua.Int(iv), nil
		}
		fv, err := strconv.ParseFloat(numStr, 64)
		if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
			return moelua.Nil(), fmt.Errorf("number out of range: %s", numStr)
		}
		return moelua.Float(fv), nil
	}

	numStr := s[start:i]
	fv, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
		return moelua.Nil(), fmt.Errorf("invalid number: %s", numStr)
	}
	return moelua.Float(fv), nil
}

func (d *jsonDecoder) syntaxError(msg string) error {
	return fmt.Errorf("%s at byte offset %d", msg, d.pos)
}
