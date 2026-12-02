// Package lualib provides the Go half of the bcn Lua service template.
package lualib

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"time"
	"uuid"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/timer"
)

// CoreModule is the name required by bcn.lua for the Go-backed helpers.
const CoreModule = "bcn.core"

// Core loads bcn.core: json, uuid, now and sha256, all computed in Go without a message.
func Core(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	null, err := NullValue(s)
	if err != nil {
		return nil, err
	}
	module, err := namespace(s, map[string]any{
		"json": map[string]any{
			"encode": moelua.GoFunc1(jsonEncode),
			"decode": moelua.GoFunc1(jsonDecode),
			"array":  moelua.GoFunc1(jsonArray),
			"null":   null,
		},
		"uuid": map[string]any{
			"v7":  moelua.GoFunc1(uuidV7),
			"v5":  moelua.GoFunc1(uuidV5),
			"url": "6ba7b811-9dad-11d1-80b4-00c04fd430c8",
		},
		"now":    moelua.GoFunc1(now),
		"sha256": moelua.GoFunc1(sha256Hex),
		// the protocol .timer sends expiries on, and its upper delay bound
		"timer_protocol":     moelua.Int(timer.PType),
		"timer_max_delay_ms": moelua.Int(timer.MaxDelayMs),
	})
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

func namespace(s *moelua.State, fields map[string]any) (moelua.Value, error) {
	tbl, err := s.TryNewTable(0, len(fields))
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	for name, field := range fields {
		var v moelua.Value
		switch f := field.(type) {
		case moelua.GoFunc1:
			v, err = s.TryNewFunc1(name, f)
		case map[string]any:
			v, err = namespace(s, f)
		case string:
			v, err = s.TryString(f)
		case moelua.Value:
			v = f
		}
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString(name, v); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

func uuidV7(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return s.TryString(uuid.NewV7().String())
}

// uuidV5 is uuid.v5(namespace, name), RFC 9562 name-based with SHA-1.
func uuidV5(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	ns, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	name, err := ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	space, err := uuid.Parse(ns)
	if err != nil {
		return moelua.Nil(), err
	}
	h := sha1.New()
	h.Write(space[:])
	h.Write([]byte(name))
	var u uuid.UUID
	copy(u[:], h.Sum(nil))
	u[6] = u[6]&0x0f | 0x50
	u[8] = u[8]&0x3f | 0x80
	return s.TryString(u.String())
}

func now(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(time.Now().UnixMilli()), nil
}

func sha256Hex(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	sum := sha256.Sum256([]byte(str))
	return s.TryString(hex.EncodeToString(sum[:]))
}
