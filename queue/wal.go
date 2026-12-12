package queue

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// On-disk layout:
//
//	file  := magic frame*
//	magic := "DTQLOG1\n"
//	frame := length:u32 crc:u32 body[length]          (little endian)
//	crc   := CRC32-C over the 4 length bytes, then body
//	body  := kind:u8 seq:u64 token:u64 at:i64 attempts:u32 done:u64
//	         idLen:u16 id[idLen] payload[rest]
//
// The CRC covers the length so that a corrupted length is detected instead of
// silently misframing every record after it.

var logMagic = []byte("DTQLOG1\n")

const (
	frameHeaderSize = 8
	fixedBodySize   = 1 + 8 + 8 + 8 + 4 + 8 + 2
	maxIDLen        = 1<<16 - 1
	maxBodySize     = fixedBodySize + maxIDLen + MaxPayload
)

// ErrCorrupt means the log holds damage that is not a torn final write, or a
// record that does not fit the state. Opening refuses rather than discard
// data that may already have been acknowledged.
var ErrCorrupt = errors.New("queue: log corrupt")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// RecoveryInfo describes what opening a log found.
type RecoveryInfo struct {
	Records        int   // records replayed
	TruncatedBytes int64 // bytes of torn tail removed
}

func frameCRC(lenBytes, body []byte) uint32 {
	return crc32.Update(crc32.Update(0, crcTable, lenBytes), crcTable, body)
}

// appendFrame appends the framed encoding of r to dst.
func appendFrame(dst []byte, r record) ([]byte, error) {
	if len(r.id) > maxIDLen {
		return dst, fmt.Errorf("queue: task id longer than %d bytes", maxIDLen)
	}
	if len(r.payload) > MaxPayload {
		return dst, ErrPayloadTooLarge
	}
	le := binary.LittleEndian
	start := len(dst)
	dst = append(dst, make([]byte, frameHeaderSize)...)
	dst = append(dst, byte(r.kind))
	dst = le.AppendUint64(dst, r.seq)
	dst = le.AppendUint64(dst, r.token)
	dst = le.AppendUint64(dst, uint64(r.at))
	dst = le.AppendUint32(dst, r.attempts)
	dst = le.AppendUint64(dst, r.done)
	dst = le.AppendUint16(dst, uint16(len(r.id)))
	dst = append(dst, r.id...)
	dst = append(dst, r.payload...)

	body := dst[start+frameHeaderSize:]
	le.PutUint32(dst[start:], uint32(len(body)))
	le.PutUint32(dst[start+4:], frameCRC(dst[start:start+4], body))
	return dst, nil
}

// decodeBody parses a frame body. The result does not alias b.
func decodeBody(b []byte) (record, error) {
	if len(b) < fixedBodySize {
		return record{}, fmt.Errorf("body %d bytes, need %d", len(b), fixedBodySize)
	}
	le := binary.LittleEndian
	r := record{
		kind:     kind(b[0]),
		seq:      le.Uint64(b[1:]),
		token:    le.Uint64(b[9:]),
		at:       int64(le.Uint64(b[17:])),
		attempts: le.Uint32(b[25:]),
		done:     le.Uint64(b[29:]),
	}
	idLen := int(le.Uint16(b[37:]))
	rest := b[fixedBodySize:]
	if len(rest) < idLen {
		return record{}, fmt.Errorf("id length %d exceeds body", idLen)
	}
	r.id = TaskID(rest[:idLen])
	if p := rest[idLen:]; len(p) > 0 {
		r.payload = append([]byte(nil), p...)
	}
	return r, nil
}

// scanFrames reads frames from r, which starts at file offset start of a file
// of the given size, and passes each record to fn. It returns the offset just
// past the last good frame. damaged reports a bad frame that does not reach
// EOF; whether that is a zero-filled tail or real corruption is the caller's
// call. A bad frame that reaches EOF is a torn write and is simply not counted.
func scanFrames(r io.Reader, start, size int64, fn func(record) error) (valid int64, n int, damaged bool, err error) {
	br := bufio.NewReaderSize(r, 64<<10)
	le := binary.LittleEndian
	var hdr [frameHeaderSize]byte
	var body []byte
	off := start
	for off < size {
		if size-off < frameHeaderSize {
			return off, n, false, nil // torn header
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return off, n, false, err
		}
		length := int64(le.Uint32(hdr[:4]))
		end := off + frameHeaderSize + length
		if length < fixedBodySize || length > maxBodySize {
			return off, n, end < size, nil
		}
		if end > size {
			return off, n, false, nil // torn body
		}
		if int64(cap(body)) < length {
			body = make([]byte, length)
		}
		body = body[:length]
		if _, err := io.ReadFull(br, body); err != nil {
			return off, n, false, err
		}
		if frameCRC(hdr[:4], body) != le.Uint32(hdr[4:]) {
			return off, n, end < size, nil
		}
		rec, err := decodeBody(body)
		if err != nil {
			return off, n, false, fmt.Errorf("%w: offset %d: %v", ErrCorrupt, off, err)
		}
		if err := fn(rec); err != nil {
			return off, n, false, fmt.Errorf("%w: offset %d: %v", ErrCorrupt, off, err)
		}
		n++
		off = end
	}
	return off, n, false, nil
}

// wal is an append-only log file. Every append is fsynced before it returns.
// It is not safe for concurrent use; the engine serializes access.
type wal struct {
	path string
	f    *os.File
	size int64 // offset of the next frame; everything before it is durable
	buf  []byte
}

var _ sink = (*wal)(nil)

// openWAL opens or creates the log at path, replays every record into fn, and
// truncates a torn tail. On error nothing is truncated.
func openWAL(path string, fn func(record) error) (*wal, RecoveryInfo, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, RecoveryInfo{}, err
	}
	w := &wal{path: path, f: f}
	info, err := w.recover(path, fn)
	if err != nil {
		f.Close()
		return nil, info, err
	}
	return w, info, nil
}

func (w *wal) recover(path string, fn func(record) error) (RecoveryInfo, error) {
	var info RecoveryInfo
	st, err := w.f.Stat()
	if err != nil {
		return info, err
	}
	size, m := st.Size(), int64(len(logMagic))

	if size < m {
		// New file, or a crash while writing the magic.
		head := make([]byte, size)
		if _, err := w.f.ReadAt(head, 0); err != nil {
			return info, err
		}
		if !bytes.HasPrefix(logMagic, head) {
			return info, fmt.Errorf("%w: %s is not a queue log", ErrCorrupt, path)
		}
		if err := w.f.Truncate(0); err != nil {
			return info, err
		}
		if _, err := w.f.WriteAt(logMagic, 0); err != nil {
			return info, err
		}
		if err := w.f.Sync(); err != nil {
			return info, err
		}
		// Make the new directory entry durable too, or the file can vanish.
		if err := syncDir(filepath.Dir(path)); err != nil {
			return info, err
		}
		info.TruncatedBytes = size
		w.size = m
		return info, nil
	}

	head := make([]byte, m)
	if _, err := w.f.ReadAt(head, 0); err != nil {
		return info, err
	}
	if !bytes.Equal(head, logMagic) {
		return info, fmt.Errorf("%w: %s is not a queue log", ErrCorrupt, path)
	}

	valid, n, damaged, err := scanFrames(io.NewSectionReader(w.f, m, size-m), m, size, fn)
	info.Records = n
	if err != nil {
		return info, err
	}
	if damaged {
		zero, err := allZero(w.f, valid, size)
		if err != nil {
			return info, err
		}
		if !zero {
			return info, fmt.Errorf("%w: bad record at offset %d with data after it (file size %d)", ErrCorrupt, valid, size)
		}
	}
	if valid < size {
		if err := w.f.Truncate(valid); err != nil {
			return info, err
		}
		if err := w.f.Sync(); err != nil {
			return info, err
		}
		info.TruncatedBytes = size - valid
	}
	w.size = valid
	return info, nil
}

func (w *wal) append(r record) error {
	buf, err := appendFrame(w.buf[:0], r)
	if err != nil {
		return err
	}
	if cap(buf) <= 1<<20 {
		w.buf = buf // reuse small buffers; let big ones be collected
	}
	if _, err := w.f.WriteAt(buf, w.size); err != nil {
		_ = w.f.Truncate(w.size) // best effort; the engine fails stop regardless
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.size += int64(len(buf))
	return nil
}

func (w *wal) close() error { return w.f.Close() }

// compactSuffix names the temporary file a rewrite builds before renaming it
// over the log. One left behind by a crash is incomplete by definition.
const compactSuffix = ".compact"

// replaceWith atomically swaps the log's contents for recs: write a new file,
// fsync it, rename it over the log, fsync the directory.
//
// A crash at any point leaves either the complete old log or the complete new
// one, and both describe the same state. If an error is returned with
// fatal == false, the old log is still in use and nothing changed. fatal ==
// true means the rename happened but could not be made durable, so which file
// survives a crash is unknown and the caller must stop writing.
func (w *wal) replaceWith(recs []record) (fatal bool, err error) {
	tmp := w.path + compactSuffix
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return false, err
	}
	abort := func(err error) (bool, error) {
		f.Close()
		os.Remove(tmp)
		return false, err
	}

	bw := bufio.NewWriterSize(f, 1<<20)
	size := int64(len(logMagic))
	if _, err := bw.Write(logMagic); err != nil {
		return abort(err)
	}
	var buf []byte
	for _, r := range recs {
		if buf, err = appendFrame(buf[:0], r); err != nil {
			return abort(err)
		}
		if _, err := bw.Write(buf); err != nil {
			return abort(err)
		}
		size += int64(len(buf))
	}
	if err := bw.Flush(); err != nil {
		return abort(err)
	}
	if err := f.Sync(); err != nil {
		return abort(err)
	}
	if err := os.Rename(tmp, w.path); err != nil {
		return abort(err)
	}

	// The new file is now the log. Keep its descriptor (opened read-write) for
	// future appends; the old descriptor points at an unlinked file.
	old := w.f
	w.f, w.size = f, size
	old.Close()
	if err := syncDir(filepath.Dir(w.path)); err != nil {
		return true, err
	}
	return false, nil
}

// removeStaleCompaction deletes a temporary file left by a crash mid-rewrite.
// The caller must hold the log's lock.
func removeStaleCompaction(path string) error {
	err := os.Remove(path + compactSuffix)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// fileSize reports the log's current size in bytes.
func (w *wal) fileSize() int64 { return w.size }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func allZero(f *os.File, from, to int64) (bool, error) {
	buf := make([]byte, 64<<10)
	for off := from; off < to; {
		n := int64(len(buf))
		if to-off < n {
			n = to - off
		}
		if _, err := f.ReadAt(buf[:n], off); err != nil {
			return false, err
		}
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		off += n
	}
	return true, nil
}
