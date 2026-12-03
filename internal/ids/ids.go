// Package ids derives deterministic name-based UUIDs for local identifiers.
package ids

import (
	"crypto/sha1"
	"uuid"
)

// URL is RFC 9562's URL namespace UUID.
var URL = uuid.MustParse("6ba7b811-9dad-11d1-80b4-00c04fd430c8")

// V5 computes an RFC 9562 version 5 (SHA-1) name-based UUID. The standard
// library's uuid package has no name-based constructor.
func V5(namespace uuid.UUID, name string) string {
	h := sha1.New()
	h.Write(namespace[:])
	h.Write([]byte(name))
	var u uuid.UUID
	copy(u[:], h.Sum(nil))
	u[6] = u[6]&0x0f | 0x50
	u[8] = u[8]&0x3f | 0x80
	return u.String()
}
