package lualib

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"mime"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/yuchanns/moelua"
)

// These value transformations execute in the calling VM, without actor messages.
// fn must not retain the input string past return (including inside returned errors).
func stringTransform(fn func(string) (string, error)) moelua.GoFunc1 {
	return func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		text, err := ArgStringView(s, args, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		out, err := fn(text)
		if err != nil {
			return moelua.Nil(), err
		}
		return s.NewString(out)
	}
}

func base64Encoding(s *moelua.State, args []moelua.Value) (*base64.Encoding, error) {
	variant := "standard"
	if !Arg(args, 1).IsNil() {
		var err error
		variant, err = ArgStringView(s, args, 1)
		if err != nil {
			return nil, err
		}
	}
	switch variant {
	case "standard":
		return base64.StdEncoding, nil
	case "raw":
		return base64.RawStdEncoding, nil
	case "url":
		return base64.URLEncoding, nil
	case "rawurl":
		return base64.RawURLEncoding, nil
	default:
		return nil, fmt.Errorf("base64: unknown variant %q", variant)
	}
}

func hexEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	dst := make([]byte, hex.EncodedLen(len(v)))
	hex.Encode(dst, []byte(v))
	return NewOwnedString(s, dst)
}

func hexDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	b, err := hex.DecodeString(v)
	if err != nil {
		return moelua.Nil(), err
	}
	return NewOwnedString(s, b)
}

func base64Encode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	data, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	enc, err := base64Encoding(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	dst := make([]byte, enc.EncodedLen(len(data)))
	enc.Encode(dst, []byte(data))
	return NewOwnedString(s, dst)
}

func base64Decode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	data, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	enc, err := base64Encoding(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	out, err := enc.DecodeString(data)
	if err != nil {
		return moelua.Nil(), err
	}
	return NewOwnedString(s, out)
}

func queryEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v := Arg(args, 0)
	if !v.IsTable() {
		return moelua.Nil(), fmt.Errorf("url.query_encode expects a table")
	}
	values := url.Values{}
	err := s.TableOf(v).ForEach(func(k, v moelua.Value) error {
		key, ok := s.StringView(k)
		if !ok {
			return fmt.Errorf("argument 1 must be a string")
		}
		add := func(v moelua.Value) error {
			text, ok := s.StringView(v)
			if !ok {
				return fmt.Errorf("argument 1 must be a string")
			}
			values.Add(key, text)
			return nil
		}
		if v.IsTable() {
			t := s.TableOf(v)
			for i, n := int64(1), t.Len(); i <= n; i++ {
				if err := add(t.GetInt(i)); err != nil {
					return err
				}
			}
			return nil
		}
		return add(v)
	})
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(values.Encode())
}

func queryDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	values, err := url.ParseQuery(text)
	if err != nil {
		return moelua.Nil(), err
	}
	out := make(map[string]any, len(values))
	for name, list := range values {
		out[name] = list
	}
	return Namespace(s, out)
}

func encodingFields() map[string]any {
	return map[string]any{
		"base64": map[string]any{"encode": moelua.GoFunc1(base64Encode), "decode": moelua.GoFunc1(base64Decode)},
		"hex": map[string]any{
			"encode": moelua.GoFunc1(hexEncode),
			"decode": moelua.GoFunc1(hexDecode),
		},
		"url": map[string]any{
			"parse": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
				text, err := ArgString(s, args, 0)
				if err != nil {
					return moelua.Nil(), err
				}
				u, err := url.Parse(text)
				if err != nil {
					return moelua.Nil(), err
				}
				return Namespace(s, map[string]any{"scheme": u.Scheme, "host": u.Host, "hostname": u.Hostname(), "port": u.Port(), "path": u.Path, "raw_query": u.RawQuery, "fragment": u.Fragment})
			}),
			// QueryEscape covers every reserved byte; percent encoding uses %20 rather than +.
			"quote": stringTransform(func(v string) (string, error) { return strings.ReplaceAll(url.QueryEscape(v), "+", "%20"), nil }),
			"unquote": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
				text, err := ArgString(s, args, 0)
				if err != nil {
					return moelua.Nil(), err
				}
				out, err := url.PathUnescape(text)
				if err != nil {
					return moelua.Nil(), err
				}
				return s.NewString(out)
			}),
			"query_encode": moelua.GoFunc1(queryEncode), "query_decode": moelua.GoFunc1(queryDecode),
		},
		"mime": map[string]any{
			"parse": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
				text, err := ArgStringView(s, args, 0)
				if err != nil {
					return moelua.Nil(), err
				}
				kind, params, err := mime.ParseMediaType(text)
				if err != nil {
					return moelua.Nil(), err
				}
				values := make(map[string]any, len(params))
				for k, v := range params {
					values[k] = v
				}
				return Namespace(s, map[string]any{"type": kind, "parameters": values})
			}),
			"type":      stringTransform(func(v string) (string, error) { return mime.TypeByExtension(path.Ext(v)), nil }),
			"extension": stringTransform(func(v string) (string, error) { return MIMEExtension(v), nil }),
		},
		"time": map[string]any{"parse": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			v, err := ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			t, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				return moelua.Nil(), err
			}
			return moelua.Int(t.UnixMilli()), nil
		})},
		"path": pathFields(),
		"text": textFields(),
	}
}

// MIMEExtension selects the conventional extension when the standard table has aliases.
func MIMEExtension(mediaType string) string {
	mediaType, _, err := mime.ParseMediaType(mediaType)
	if err != nil || mediaType == "application/octet-stream" {
		return ""
	}
	switch mediaType {
	case "image/jpeg":
		return ".jpg"
	case "text/plain":
		return ".txt"
	case "audio/mpeg":
		return ".mp3"
	case "video/mpeg":
		return ".mpeg"
	}
	exts, _ := mime.ExtensionsByType(mediaType)
	if len(exts) > 0 {
		return exts[0]
	}
	return ""
}
