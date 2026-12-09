package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/edsrzf/mmap-go"
)

type segment struct {
	baseOff      uint64
	dir          string // directory containing this segment's files
	logName      string // .log file name, relative to dir
	idxName      string // .idx file name, relative to dir
	logFile      *os.File
	idxFile      *os.File
	pos          int64
	preallocSize int64
	createdAt    time.Time
	mapMu        sync.RWMutex
	mmapData     mmap.MMap
	idxMMap      mmap.MMap  // Memory-mapped index region for closed historical segment
	sendMu       sync.Mutex // serializes position-based zero-copy sends over sendFile
	sendFile     *os.File   // read-only handle for zero-copy payload sends, opened lazily
	sealed       chan struct{} // closed when the background seal fsync returns; nil when none started
	sealErr      error         // the seal fsync's outcome, readable once sealed is closed
}

// sealSync is the seal fsync; tests replace it to hold a seal open.
var sealSync = syncData

// sealAsync maps (when mapping) and fsyncs the sealed log off the caller's lock, reporting a failure through onErr.
func (s *segment) sealAsync(mapping bool, onErr func(error)) {
	s.sealed = make(chan struct{})
	go func() {
		defer close(s.sealed)
		// Readers fall back to ReadAt until the mapping lands, so map first:
		// the fsync can take seconds and readers gain nothing from waiting on it.
		if mapping {
			if err := s.enableMMap(); err != nil {
				s.sealErr = err
				onErr(err)
				return
			}
		}
		if err := sealSync(s.logFile); err != nil {
			s.sealErr = err
			onErr(err)
		}
	}()
}

// waitSealed blocks until a background seal fsync has returned and reports its outcome.
func (s *segment) waitSealed() error {
	if s.sealed == nil {
		return nil
	}
	<-s.sealed
	return s.sealErr
}

// openSegment creates or opens the segment files for baseOff inside dir.
func openSegment(dir string, baseOff uint64, preallocSize int64) (*segment, error) {
	logName := fmt.Sprintf("%020d.log", baseOff)
	idxName := fmt.Sprintf("%020d.idx", baseOff)

	logCreated := false
	if _, err := os.Stat(filepath.Join(dir, logName)); errors.Is(err, fs.ErrNotExist) {
		logCreated = true
	}
	logFile, err := openSegmentFile(filepath.Join(dir, logName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	if info, err := logFile.Stat(); err == nil && info.Size() == 0 && preallocSize > 0 {
		if err := preallocate(logFile, preallocSize); err != nil {
			_ = logFile.Close()
			return nil, err
		}
	}

	idxCreated := false
	if _, err := os.Stat(filepath.Join(dir, idxName)); errors.Is(err, fs.ErrNotExist) {
		idxCreated = true
	}
	idxFile, err := openSegmentFile(filepath.Join(dir, idxName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}

	if logCreated || idxCreated {
		root, err := os.OpenRoot(dir)
		if err != nil {
			_ = logFile.Close()
			_ = idxFile.Close()
			return nil, err
		}
		defer root.Close()
		if err := syncDir(root); err != nil {
			_ = logFile.Close()
			_ = idxFile.Close()
			return nil, err
		}
	}

	createdAt := time.Now()
	if info, err := logFile.Stat(); err == nil {
		createdAt = info.ModTime()
	}

	return &segment{
		baseOff:      baseOff,
		dir:          dir,
		logName:      logName,
		idxName:      idxName,
		logFile:      logFile,
		idxFile:      idxFile,
		preallocSize: preallocSize,
		createdAt:    createdAt,
	}, nil
}

// views returns the segment's current log and index mappings.
func (s *segment) views() (logData, idxData mmap.MMap) {
	s.mapMu.RLock()
	defer s.mapMu.RUnlock()
	return s.mmapData, s.idxMMap
}

// Map the segment into read-only memory once closed for production zero-copy reads.
// The extra open handles are obtained through an os.Root scoped to the segment
// directory because the segment's own handles may have been opened relative to
// a root (see openSegment).
func (s *segment) enableMMap() error {
	s.mapMu.Lock()
	defer s.mapMu.Unlock()
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()

	if s.mmapData == nil {
		if info, err := s.logFile.Stat(); err == nil && info.Size() > 0 {
			mf, err := root.Open(s.logName)
			if err != nil {
				return err
			}
			m, err := mmap.Map(mf, mmap.RDONLY, 0)
			_ = mf.Close()
			if err != nil {
				return err
			}
			s.mmapData = m
		}
	}
	if s.idxMMap == nil {
		if info, err := s.idxFile.Stat(); err == nil && info.Size() > 0 {
			mf, err := root.Open(s.idxName)
			if err != nil {
				return err
			}
			m, err := mmap.Map(mf, mmap.RDONLY, 0)
			_ = mf.Close()
			if err != nil {
				return err
			}
			s.idxMMap = m
		}
	}
	return nil
}

// sendFD opens (once) a read-only handle used for zero-copy payload sends.
func (s *segment) sendFD() (*os.File, error) {
	s.mapMu.Lock()
	defer s.mapMu.Unlock()
	if s.sendFile != nil {
		return s.sendFile, nil
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(s.logName)
	if err != nil {
		return nil, err
	}
	s.sendFile = f
	return f, nil
}

// readBytes copies len(dst) bytes at pos into dst, preferring the read mapping.
func (s *segment) readBytes(dst []byte, pos int64) bool {
	logData, _ := s.views()
	if len(logData) >= int(pos)+len(dst) {
		copy(dst, logData[pos:int(pos)+len(dst)])
		return true
	}
	if s.logFile == nil {
		return false
	}
	_, err := s.logFile.ReadAt(dst, pos)
	return err == nil
}

func (s *segment) readIndexEntry(offset uint64) (pos int64, length int64, err error) {
	idxPos := int64(offset-s.baseOff) * rawIndexEntrySize
	var buf [rawIndexEntrySize]byte

	// Zero-copy read from mapped .idx file if historical, otherwise syscall ReadAt
	_, idxData := s.views()
	if len(idxData) >= int(idxPos+rawIndexEntrySize) {
		copy(buf[:], idxData[idxPos:idxPos+rawIndexEntrySize])
	} else if _, err := s.idxFile.ReadAt(buf[:], idxPos); err != nil {
		return 0, 0, err
	}

	entry := UnmarshalRawIndexEntry(buf[:])
	if entry.len < (minRecordSize - recordLengthSize) {
		return 0, 0, ErrOffsetNotFound
	}
	return entry.pos, entry.len, nil
}

// writeIndex appends an index entry during recovery, before the WAL flusher starts.
func (s *segment) writeIndex(pos, len int64) error {
	var buf [rawIndexEntrySize]byte
	rawIndexEntry{pos: pos, len: len}.MarshalBinary(&buf)
	_, err := s.idxFile.Write(buf[:])
	return err
}

// indexWriteHook, when non-nil, receives every live index write's offset and length so tests can assert batching.
var indexWriteHook func(off int64, n int)

// writeIndexAt writes an index entry; only the WAL flusher calls it on a live segment.
func (s *segment) writeIndexAt(idxPos, pos, len int64) error {
	var buf [rawIndexEntrySize]byte
	rawIndexEntry{pos: pos, len: len}.MarshalBinary(&buf)
	if indexWriteHook != nil {
		indexWriteHook(idxPos, rawIndexEntrySize)
	}
	_, err := s.idxFile.WriteAt(buf[:], idxPos)
	return err
}

// writeIndexBatch writes consecutive index entries in one syscall; the
// segment's batch writer and the WAL's index writes share it.
func writeIndexBatch(idxFile *os.File, s sinkIndex) error {
	if s.empty() {
		return nil
	}
	buf := encodeIndexBatch(s)
	_, err := idxFile.WriteAt(buf.b, s.Start)
	buf.release(maxIndexKeepBytes)
	return err
}

// writeIndexBatchAt writes consecutive index entries in one syscall.
func (s *segment) writeIndexBatchAt(idxPos int64, positions, lengths []int64) error {
	return writeIndexBatch(s.idxFile, sinkIndex{Start: idxPos, Positions: positions, Lengths: lengths})
}

// recover loads the segment's index, rebuilding it from the log when it does not
// validate; torn reports that the rebuild cut off a partial or corrupt tail record.
func (s *segment) recover() (entries []rawIndexEntry, torn bool, err error) {
	logInfo, err := s.logFile.Stat()
	if err != nil {
		return nil, false, err
	}
	idxInfo, err := s.idxFile.Stat()
	if err != nil {
		return nil, false, err
	}

	if entries, ok := s.tryFastRecovery(logInfo.Size(), idxInfo.Size()); ok {
		return entries, false, nil
	}

	return s.rebuild()
}

func (s *segment) tryFastRecovery(logSize, idxSize int64) ([]rawIndexEntry, bool) {
	if idxSize == 0 || idxSize%rawIndexEntrySize != 0 {
		return nil, false
	}

	var lastBuf [rawIndexEntrySize]byte
	if _, err := s.idxFile.ReadAt(lastBuf[:], idxSize-rawIndexEntrySize); err != nil {
		return nil, false
	}

	lastEntry := UnmarshalRawIndexEntry(lastBuf[:])
	if lastEntry.pos+lastEntry.len > logSize {
		return nil, false
	}

	buf := make([]byte, idxSize)
	if _, err := s.idxFile.ReadAt(buf, 0); err != nil {
		return nil, false
	}

	entries := make([]rawIndexEntry, idxSize/rawIndexEntrySize)
	for i := range entries {
		entries[i] = UnmarshalRawIndexEntry(buf[i*rawIndexEntrySize : (i+1)*rawIndexEntrySize])
	}
	s.pos = lastEntry.pos + lastEntry.len
	return entries, true
}

// rebuild re-derives the index by walking the log up to its first unwritten,
// partial, or corrupt record; torn reports that it stopped at one of the latter two.
func (s *segment) rebuild() (entries []rawIndexEntry, torn bool, err error) {
	_ = s.idxFile.Truncate(0)

	var pos int64

	for {
		var lenBuf [recordLengthSize]byte
		n, _ := s.logFile.ReadAt(lenBuf[:], pos)
		if n < recordLengthSize {
			break
		}

		bodyLen := binary.BigEndian.Uint32(lenBuf[:])
		if bodyLen == 0 {
			break // Stop at unwritten pre-allocated zeroes
		}
		total := int64(recordLengthSize) + int64(bodyLen)

		body := make([]byte, bodyLen)
		n, _ = s.logFile.ReadAt(body, pos+int64(recordLengthSize))
		if int64(n) < int64(bodyLen) {
			torn = true // partial write
			break
		}

		if _, _, _, _, err := decodeRecord(body); err != nil {
			torn = true // checksum mismatch
			break
		}

		entries = append(entries, rawIndexEntry{pos: pos, len: total})
		_ = s.writeIndex(pos, total)
		pos += total
	}

	s.pos = pos
	// Truncate the log file to remove any torn/written-beyond-last-valid bytes
	if err := s.logFile.Truncate(s.pos); err != nil {
		return nil, false, err
	}
	// Restore preallocated capacity if active segment contains fewer bytes than prealloc target
	if s.preallocSize > s.pos {
		_ = s.logFile.Truncate(s.preallocSize)
	}
	if err := s.logFile.Sync(); err != nil {
		return nil, false, err
	}
	if err := s.idxFile.Sync(); err != nil {
		return nil, false, err
	}
	return entries, torn, nil
}

func (s *segment) diskSize() int64 {
	var total int64
	if s.logFile != nil {
		if info, err := s.logFile.Stat(); err == nil {
			total += info.Size()
		}
	}
	if s.idxFile != nil {
		if info, err := s.idxFile.Stat(); err == nil {
			total += info.Size()
		}
	}
	return total
}

func (s *segment) nextOffset() uint64 {
	_, idxData := s.views()
	if len(idxData) > 0 {
		return s.baseOff + uint64(len(idxData)/rawIndexEntrySize)
	}
	if s.idxFile != nil {
		if info, err := s.idxFile.Stat(); err == nil && info.Size() > 0 {
			return s.baseOff + uint64(info.Size()/rawIndexEntrySize)
		}
	}
	return s.baseOff
}

// lastTimestamp returns the timestamp of the segment's newest record. ok is
// false when the segment holds no records or its tail cannot be read.
func (s *segment) lastTimestamp() (time.Time, bool) {
	count := s.indexCount()
	if count == 0 {
		return time.Time{}, false
	}

	idxPos := int64(count-1) * rawIndexEntrySize
	var buf [rawIndexEntrySize]byte
	_, idxData := s.views()
	if len(idxData) >= int(idxPos+rawIndexEntrySize) {
		copy(buf[:], idxData[idxPos:idxPos+rawIndexEntrySize])
	} else if _, err := s.idxFile.ReadAt(buf[:], idxPos); err != nil {
		return time.Time{}, false
	}
	entry := UnmarshalRawIndexEntry(buf[:])
	if entry.len < minRecordSize {
		return time.Time{}, false
	}

	rec := make([]byte, entry.len)
	logData, _ := s.views()
	if len(logData) >= int(entry.pos+entry.len) {
		copy(rec, logData[entry.pos:entry.pos+entry.len])
	} else if _, err := s.logFile.ReadAt(rec, entry.pos); err != nil {
		return time.Time{}, false
	}
	_, ts, _, _, err := decodeRecord(rec[recordLengthSize:])
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

// indexCount returns the number of index slots the segment holds.
func (s *segment) indexCount() int {
	_, idxData := s.views()
	if len(idxData) > 0 {
		return len(idxData) / rawIndexEntrySize
	}
	if s.idxFile != nil {
		if info, err := s.idxFile.Stat(); err == nil {
			return int(info.Size() / rawIndexEntrySize)
		}
	}
	return 0
}

// unmap releases the segment's read mappings so its files can be rewritten.
func (s *segment) unmap() error {
	s.mapMu.Lock()
	defer s.mapMu.Unlock()
	var err error
	if s.mmapData != nil {
		err = s.mmapData.Unmap()
		s.mmapData = nil
	}
	if s.idxMMap != nil {
		if e := s.idxMMap.Unmap(); e != nil && err == nil {
			err = e
		}
		s.idxMMap = nil
	}
	return err
}

func (s *segment) destroy() (int64, error) {
	freed := s.diskSize()

	// 1. First unmap memory regions and close file handles
	_ = s.Close()

	// 2. Unlink physical files through an os.Root scoped to the segment
	// directory so no path can escape it.
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return freed, err
	}
	defer root.Close()

	err1 := root.Remove(s.logName)
	err2 := root.Remove(s.idxName)

	if err1 != nil && !errors.Is(err1, fs.ErrNotExist) {
		return freed, err1
	}
	if err2 != nil && !errors.Is(err2, fs.ErrNotExist) {
		return freed, err2
	}
	return freed, nil
}

func (s *segment) Close() error {
	// The seal fsync still holds the log handle; let it finish before closing it.
	firstErr := s.waitSealed()

	// Unmap first: Windows refuses to truncate a file with a mapped section open.
	mmapErr := s.unmap()

	// Trim unused pre-allocated capacity; a real shrink makes the directory entry worth syncing.
	if s.logFile != nil && s.pos >= 0 {
		if info, err := s.logFile.Stat(); err == nil && info.Size() != s.pos {
			if err := s.logFile.Truncate(s.pos); err != nil {
				firstErr = err
			} else if err := syncData(s.logFile); err != nil {
				firstErr = err
			} else if s.dir != "" {
				if root, err := os.OpenRoot(s.dir); err != nil {
					firstErr = err
				} else {
					if err := syncDir(root); err != nil {
						firstErr = err
					}
					_ = root.Close()
				}
			}
		}
	}

	if s.logFile != nil {
		if err := s.logFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.idxFile != nil {
		if err := s.idxFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	s.mapMu.Lock()
	if s.sendFile != nil {
		if err := s.sendFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.sendFile = nil
	}
	s.mapMu.Unlock()

	if mmapErr != nil && firstErr == nil {
		firstErr = mmapErr
	}
	return firstErr
}
