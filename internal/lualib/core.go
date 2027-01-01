// Package lualib provides the Go half of the bcn Lua service template.
package lualib

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"math/big"
	"os"
	"time"
	"uuid"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/ids"
)

// CoreModule is the name required by bcn.lua for the Go-backed helpers.
const CoreModule = "bcn.core"

// Core loads bcn.core: json, uuid, now, crypto and the encodings, all computed in Go without a message.
func Core(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	null, err := NullValue(s)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{
		"json": map[string]any{
			"encode":      moelua.GoFunc1(jsonEncode),
			"decode":      moelua.GoFunc1(jsonDecode),
			"array":       moelua.GoFunc1(jsonArray),
			"is_array":    moelua.GoFunc1(jsonIsArray),
			"strip_nulls": moelua.GoFunc1(jsonStripNulls),
			"null":        null,
		},
		"yaml": map[string]any{
			"encode": moelua.GoFunc1(yamlEncode),
			"decode": moelua.GoFunc1(yamlDecode),
			"array":  moelua.GoFunc1(jsonArray),
			"null":   null,
		},
		"uuid": map[string]any{
			"v7":  moelua.GoFunc1(uuidV7),
			"v5":  moelua.GoFunc1(uuidV5),
			"url": "6ba7b811-9dad-11d1-80b4-00c04fd430c8",
		},
		"now": moelua.GoFunc1(now),
		"crypto": map[string]any{
			"sha256": stringTransform(sha256Sum),
		},
		"constant_time_equal": moelua.GoFunc1(constantTimeEqual),
		"random_token":        moelua.GoFunc1(randomToken),
		"random_int":          moelua.GoFunc1(randomInt),
		"host_path":           moelua.GoFunc1(hostPath),
		"pathsep":             string(os.PathListSeparator),
		"dirsep":              string(os.PathSeparator),
	}
	for name, value := range encodingFields() {
		fields[name] = value
	}
	module, err := Namespace(s, fields)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

// Namespace builds a Lua table of strings, string lists, Go functions, values and nested namespaces.
func Namespace(s *moelua.State, fields map[string]any) (moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, len(fields))
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	entryMark := s.PinTempMark()
	for name, field := range fields {
		var v moelua.Value
		switch f := field.(type) {
		case moelua.GoFunc:
			v, err = s.NewFunc(name, f)
		case moelua.GoFunc1:
			v, err = s.NewFunc1(name, f)
		case map[string]any:
			v, err = Namespace(s, f)
		case string:
			v, err = s.NewString(f)
		case []string:
			list, allocErr := s.NewTable(len(f), 0)
			if allocErr != nil {
				return moelua.Nil(), allocErr
			}
			if pinErr := s.PinTemp(list.Value()); pinErr != nil {
				return moelua.Nil(), pinErr
			}
			if err := MarkArray(s, list); err != nil {
				return moelua.Nil(), err
			}
			for i, text := range f {
				value, err := s.NewString(text)
				if err != nil {
					return moelua.Nil(), err
				}
				if err := list.SetInt(int64(i+1), value); err != nil {
					return moelua.Nil(), err
				}
			}
			v = list.Value()
		case moelua.Value:
			v = f
		}
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString(name, v); err != nil {
			return moelua.Nil(), err
		}
		s.UnpinTemp(entryMark)
	}
	return tbl.Value(), nil
}

func uuidV7(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return s.NewString(uuid.NewV7().String())
}

// uuidV5 implements uuid.v5(namespace, name) (RFC 9562 SHA-1 name-based UUID).
func uuidV5(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	ns, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	name, err := ArgStringView(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	space, err := uuid.Parse(ns)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(ids.V5(space, name))
}

func now(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(time.Now().UnixMilli()), nil
}

func randomToken(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	n := int64(32)
	if len(args) > 0 && !args[0].IsNil() {
		v, err := ArgInt(args, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		if v <= 0 || v > 1024 {
			return moelua.Nil(), fmt.Errorf("random_token length out of range: %d", v)
		}
		n = v
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(base64.RawURLEncoding.EncodeToString(buf))
}

func randomInt(_ *moelua.State, args []moelua.Value) (moelua.Value, error) {
	bound, err := ArgInt(args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	if bound <= 0 {
		return moelua.Nil(), fmt.Errorf("random_int bound must be positive: %d", bound)
	}
	n, err := rand.Int(rand.Reader, big.NewInt(bound))
	if err != nil {
		return moelua.Nil(), err
	}
	return moelua.Int(n.Int64()), nil
}

func hostPath(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return s.NewString(os.Getenv("PATH"))
}

func sha256Sum(v string) (string, error) {
	sum := sha256.Sum256([]byte(v))
	return string(sum[:]), nil
}

func constantTimeEqual(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	a, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	b, err := ArgStringView(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	return moelua.Bool(subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1), nil
}

// BackgroundModule is the name bcn.lua requires the background metadata hook by.
const BackgroundModule = "bcn.background"

// Background loads bcn.background: sets(job) returns the metadata sets sets(job) gives,
// or nil when the embedder set no hook, meaning one run with no metadata.
func Background(sets func(job string) []map[string]string) moelua.GoFunc {
	return func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		module, err := Namespace(s, map[string]any{
			"sets": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
				job, err := ArgString(s, args, 0)
				if err != nil || sets == nil {
					return moelua.Nil(), err
				}
				rawSets := sets(job)
				mark := s.PinTempMark()
				defer s.UnpinTemp(mark)
				list, err := s.NewTable(len(rawSets), 0)
				if err != nil {
					return moelua.Nil(), err
				}
				if err := s.PinTemp(list.Value()); err != nil {
					return moelua.Nil(), err
				}
				elemMark := s.PinTempMark()
				for i, set := range rawSets {
					t, err := s.NewTable(0, len(set))
					if err != nil {
						return moelua.Nil(), err
					}
					if err := s.PinTemp(t.Value()); err != nil {
						return moelua.Nil(), err
					}
					for k, v := range set {
						sv, err := s.NewString(v)
						if err == nil {
							err = t.SetString(k, sv)
						}
						if err != nil {
							return moelua.Nil(), err
						}
					}
					if err := list.SetInt(int64(i+1), t.Value()); err != nil {
						return moelua.Nil(), err
					}
					s.UnpinTemp(elemMark)
				}
				return list.Value(), nil
			}),
		})
		if err != nil {
			return nil, err
		}
		return []moelua.Value{module}, nil
	}
}
