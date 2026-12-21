package engine

import (
	"errors"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
)

var (
	ErrQueueExists     = errors.New("queue with this name already exists")
	ErrQueueNotFound   = errors.New("queue not found")
	ErrOffsetNotFound  = errors.New("offset not found")
	ErrMessageTooLarge = errors.New("message payload exceeds maximum allowed size")
	ErrRecordTooLarge  = errors.New("record size exceeds max segment size")
	ErrOffsetTruncated = errors.New("offset has been truncated from storage")
	ErrQueueClosed     = errors.New("queue is closed")
	ErrNoData          = errors.New("no data available")
	ErrRecordCompacted = errors.New("record has been compacted")
	ErrDiskFull        = errors.New("disk is full")

	// ErrEncryptionKey reports missing, malformed, or mismatched key material.
	ErrEncryptionKey = errors.New("encryption key")
)

// CompactionPolicy decides how a record's compaction group is derived.
type CompactionPolicy struct {
	// ExtractGroup derives a record's group from its payload. When nil, the
	// record's Group field is used. Payload bytes are ciphertext when the
	// queue seals payloads with AES.
	ExtractGroup func(payload []byte) []byte
}

// groupOf returns the effective group of a record under this policy.
func (p CompactionPolicy) groupOf(group, payload []byte) []byte {
	if p.ExtractGroup != nil {
		return p.ExtractGroup(payload)
	}
	return group
}

// Config holds per-queue configuration parameters; callers pass a spec.Resolve output, so every field is total.
type Config struct {
	Durability       spec.Durability
	Encryption       spec.Encryption
	Compaction       spec.Compaction
	MaxSegment       int64
	MaxSegmentAge    time.Duration
	MaxPayload       int64
	MaxCache         int64
	MaxFlushBytes    int64
	MaxFlushWait     time.Duration
	FlushLinger      time.Duration
	CompactionPolicy CompactionPolicy
	// MasterKeys unwraps a queue's data keys when payloads are sealed with AES.
	MasterKeys MasterKeySet
	// GateCache feeds the ring cache only after the first read, saving the
	// per-append copy on produce-only workloads. Task-style drivers that read
	// back their own appends leave it off.
	GateCache bool
}

// Async reports whether appends publish without waiting for the flusher.
func (c Config) Async() bool { return c.Durability == spec.DurabilityAsync }

// KeyedCompaction reports whether closed segments shed superseded keys.
func (c Config) KeyedCompaction() bool { return c.Compaction == spec.CompactionKeys }

// EncryptedStorage reports whether the queue directory uses OS encryption.
func (c Config) EncryptedStorage() bool { return c.Encryption == spec.EncryptionOS }

// EncryptedPayloads reports whether record payloads are sealed with AES-256-GCM.
func (c Config) EncryptedPayloads() bool { return c.Encryption == spec.EncryptionAES }

// tunables are the Config fields a live queue may change; every other field is create-only.
type tunables struct {
	MaxSegmentAge time.Duration
	MaxCache      int64
	MaxFlushBytes int64
	MaxFlushWait  time.Duration
	FlushLinger   time.Duration
}

// split separates the create-only configuration, its tunable fields zeroed, from the tunables.
func (c Config) split() (Config, tunables) {
	t := tunables{
		MaxSegmentAge: c.MaxSegmentAge,
		MaxCache:      c.MaxCache,
		MaxFlushBytes: c.MaxFlushBytes,
		MaxFlushWait:  c.MaxFlushWait,
		FlushLinger:   c.FlushLinger,
	}
	c.MaxSegmentAge, c.MaxCache, c.MaxFlushBytes, c.MaxFlushWait, c.FlushLinger = 0, 0, 0, 0, 0
	return c, t
}

// with returns c carrying the tunable values t.
func (c Config) with(t tunables) Config {
	c.MaxSegmentAge, c.MaxCache, c.MaxFlushBytes, c.MaxFlushWait, c.FlushLinger = t.MaxSegmentAge, t.MaxCache, t.MaxFlushBytes, t.MaxFlushWait, t.FlushLinger
	return c
}

// merge overlays the positive tunable fields of c onto t.
func (t tunables) merge(c Config) tunables {
	if c.MaxSegmentAge > 0 {
		t.MaxSegmentAge = c.MaxSegmentAge
	}
	if c.MaxCache > 0 {
		t.MaxCache = c.MaxCache
	}
	if c.MaxFlushBytes > 0 {
		t.MaxFlushBytes = c.MaxFlushBytes
	}
	if c.MaxFlushWait > 0 {
		t.MaxFlushWait = c.MaxFlushWait
	}
	if c.FlushLinger > 0 {
		t.FlushLinger = c.FlushLinger
	}
	return t
}
