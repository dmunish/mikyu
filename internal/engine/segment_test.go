package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSegmentWriteAndRecover(t *testing.T) {
	dir := t.TempDir()
	seg, err := openSegment(dir, 0, minSegmentPrealloc)
	require.NoError(t, err)
	defer seg.Close()

	rec1 := encodeRecord(nil, newRecordID(), time.Now(), []byte("first"), nil)
	rec2 := encodeRecord(nil, newRecordID(), time.Now(), []byte("second"), nil)
	seg.pos = 0
	_, err = seg.logFile.WriteAt(rec1, 0)
	require.NoError(t, err)
	_, err = seg.logFile.WriteAt(rec2, int64(len(rec1)))
	require.NoError(t, err)
	seg.pos = int64(len(rec1) + len(rec2))
	_ = seg.writeIndex(0, int64(len(rec1)))
	_ = seg.writeIndex(int64(len(rec1)), int64(len(rec2)))

	entries, torn, err := seg.recover()
	require.NoError(t, err)
	assert.False(t, torn)
	assert.Len(t, entries, 2)
	assert.Equal(t, int64(0), entries[0].pos)
	assert.Equal(t, int64(len(rec1)), entries[1].pos)
	assert.Equal(t, int64(len(rec2)), entries[1].len)
}

func TestSegmentRebuildOnCorruptIndex(t *testing.T) {
	dir := t.TempDir()
	seg, _ := openSegment(dir, 0, minSegmentPrealloc)
	defer seg.Close()

	rec := encodeRecord(nil, newRecordID(), time.Now(), []byte("payload"), nil)
	_, _ = seg.logFile.WriteAt(rec, 0)
	seg.pos = int64(len(rec))
	_, _ = seg.idxFile.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04})

	entries, torn, err := seg.recover()
	require.NoError(t, err)
	assert.False(t, torn, "a rebuild that reaches unwritten space cut nothing off")
	assert.Len(t, entries, 1)
	assert.Equal(t, int64(0), entries[0].pos)
	assert.Equal(t, int64(len(rec)), entries[0].len)
}

func TestSegmentTornWriteRecovery(t *testing.T) {
	dir := t.TempDir()
	seg, _ := openSegment(dir, 0, minSegmentPrealloc)
	defer seg.Close()

	rec := encodeRecord(nil, newRecordID(), time.Now(), []byte("payload"), nil)
	// Write full record, then a partial second record
	_, _ = seg.logFile.WriteAt(rec, 0)
	partial := encodeRecord(nil, newRecordID(), time.Now(), []byte("partial"), nil)
	_, _ = seg.logFile.WriteAt(partial[:len(partial)-2], int64(len(rec))) // truncated write

	entries, torn, err := seg.recover()
	require.NoError(t, err)
	assert.True(t, torn, "the partial record is cut off")
	assert.Len(t, entries, 1) // only first record recovered
}

func TestSegmentMMap(t *testing.T) {
	dir := t.TempDir()
	seg, _ := openSegment(dir, 0, minSegmentPrealloc)
	defer seg.Close()
	rec := encodeRecord(nil, newRecordID(), time.Now(), []byte("data"), nil)
	_, _ = seg.logFile.WriteAt(rec, 0)
	seg.pos = int64(len(rec))

	err := seg.enableMMap()
	require.NoError(t, err)
	assert.NotNil(t, seg.mmapData)
	assert.Equal(t, rec, []byte(seg.mmapData[:len(rec)]))
}

func TestSegmentCloseUnmapsMMap(t *testing.T) {
	dir := t.TempDir()
	seg, _ := openSegment(dir, 0, minSegmentPrealloc)
	rec := encodeRecord(nil, newRecordID(), time.Now(), []byte("data"), nil)
	_, _ = seg.logFile.WriteAt(rec, 0)
	seg.pos = int64(len(rec))
	_ = seg.enableMMap()

	err := seg.Close()
	require.NoError(t, err)
	assert.Nil(t, seg.mmapData)
}
