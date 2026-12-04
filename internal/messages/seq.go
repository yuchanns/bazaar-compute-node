package messages

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

const (
	maxUUIDv7TimestampMs = (uint64(1) << 48) - 1
	maxUUIDv7RandA       = uint16(0x0fff)
	maxSeqAttempts       = 8
)

// isUUIDv7 reports whether u carries RFC 9562 version 7 and variant 10xx bits.
func isUUIDv7(u uuid.UUID) bool {
	return u[6]>>4 == 7 && u[8]>>6 == 2
}

// nextThreadSeq returns a valid RFC 9562 UUIDv7 that is strictly greater than prev
// in canonical lowercase ASCII order. When gen yields a value at or below prev
// (same-millisecond burst, restart, handoff, or clock rollback), it advances the
// (unix_ts_ms, rand_a) counter per RFC 9562 §6.2-6.3 while keeping fresh rand_b bits.
func nextThreadSeq(prev string, gen func() uuid.UUID) (string, error) {
	cand := gen()
	if !isUUIDv7(cand) {
		return "", errorf("generated sequence is not a valid UUIDv7")
	}
	s := cand.String()
	if prev == "" || s > prev {
		return s, nil
	}
	prevUUID, err := uuid.Parse(prev)
	if err != nil || !isUUIDv7(prevUUID) {
		return "", errorf("existing thread sequence %q is not a valid UUIDv7", prev)
	}
	tsMs := uint64(prevUUID[0])<<40 |
		uint64(prevUUID[1])<<32 |
		uint64(prevUUID[2])<<24 |
		uint64(prevUUID[3])<<16 |
		uint64(prevUUID[4])<<8 |
		uint64(prevUUID[5])
	randA := uint16(prevUUID[6]&0x0f)<<8 | uint16(prevUUID[7])
	if randA < maxUUIDv7RandA {
		randA++
	} else {
		if tsMs == maxUUIDv7TimestampMs {
			return "", errorf("UUIDv7 sequence timestamp overflow")
		}
		tsMs++
		randA = 0
	}
	next := cand // preserves fresh random rand_b and variant bits in bytes [8:16]
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], tsMs)
	copy(next[0:6], tsBuf[2:8])
	next[6] = 0x70 | byte(randA>>8)
	next[7] = byte(randA)
	next[8] = (next[8] & 0x3f) | 0x80
	return next.String(), nil
}

func (s *Store) seqGenerator() func() uuid.UUID {
	if s.newSeq != nil {
		return s.newSeq
	}
	return uuid.NewV7
}

// nextSeq allocates a per-thread strictly monotonic UUIDv7 inside the current write
// transaction, anchored to the thread's persisted MAX(seq) and avoiding collisions
// with existing sequence values.
func (s *Store) nextSeq(thread actor.Thread) (string, error) {
	var prev string
	if err := s.row(`SELECT COALESCE(MAX(seq), '') FROM `+s.t.Messages+` WHERE agent_id = ? AND thread_id = ?`,
		s.agent, thread).Scan(&prev); err != nil {
		return "", err
	}
	gen := s.seqGenerator()
	floor := prev
	for range maxSeqAttempts {
		seq, err := nextThreadSeq(floor, gen)
		if err != nil {
			return "", err
		}
		var exists int
		err = s.row(`SELECT 1 FROM `+s.t.Messages+` WHERE seq = ? LIMIT 1`, seq).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return seq, nil
		}
		if err != nil {
			return "", err
		}
		floor = seq
	}
	return "", errorf("unable to allocate unique sequence for thread %s", thread)
}
