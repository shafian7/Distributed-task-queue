// Package wal is a crash-safe, append-only log of opaque records.
//
// Every Append is written and fsynced before it returns. On Open the log is
// replayed; a torn or zero-filled tail (a crash mid-append) is truncated, and
// any other damage refuses to open, so data that may already have been
// acknowledged is never silently dropped. Replace atomically swaps the whole
// log for new contents (used for compaction).
//
// On-disk layout:
//
//	file  := magic frame*
//	frame := length:u32 crc:u32 body[length]          (little endian)
//	crc   := CRC32-C over the 4 length bytes, then body
//
// The CRC covers the length so that a corrupted length is detected instead of
// silently misframing every record after it. What a body means is up to the
// caller.
package wal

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

// HeaderSize is the size of each frame's header (length + CRC).
const HeaderSize = 8

// replaceSuffix names the temporary file Replace builds before renaming it
// over the log. One left behind by a crash is incomplete by definition.
const replaceSuffix = ".compact"

// ErrCorrupt means the log holds damage that is not a torn final write, or a
// body the caller rejected during replay.
var ErrCorrupt = errors.New("log corrupt")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Format describes a particular kind of log.
type Format struct {
	// Magic identifies the file type and version; it opens every log file.
	Magic []byte
	// MinBody and MaxBody bound a valid body's length. A frame header that
	// claims a length outside them is treated as damage, not allocated.
	MinBody, MaxBody int
}

// Info describes what opening a log found.
type Info struct {
	Records        int   // records replayed
	TruncatedBytes int64 // bytes of torn tail removed
}

// Log is an open log file. It is not safe for concurrent use; callers
// serialize access.
type Log struct {
	path string
	fmt  Format
	f    *os.File
	size int64 // offset of the next frame; everything before it is durable
	buf  []byte
}

// Open opens or creates the log at path, passes every record body to replay
// in order, and truncates a torn tail. replay's argument is only valid during
// the call. If replay returns an error, Open fails with ErrCorrupt and the
// file is left untouched. Any stale Replace temp file is removed first, so
// the caller must already hold the log's Lock.
func Open(path string, f Format, replay func(body []byte) error) (*Log, Info, error) {
	if err := os.Remove(path + replaceSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, Info{}, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, Info{}, err
	}
	l := &Log{path: path, fmt: f, f: file}
	info, err := l.recover(replay)
	if err != nil {
		file.Close()
		return nil, info, err
	}
	return l, info, nil
}

func (l *Log) recover(replay func([]byte) error) (Info, error) {
	var info Info
	st, err := l.f.Stat()
	if err != nil {
		return info, err
	}
	magic := l.fmt.Magic
	size, m := st.Size(), int64(len(magic))

	if size < m {
		// New file, or a crash while writing the magic.
		head := make([]byte, size)
		if _, err := l.f.ReadAt(head, 0); err != nil {
			return info, err
		}
		if !bytes.HasPrefix(magic, head) {
			return info, fmt.Errorf("%w: %s has the wrong file type", ErrCorrupt, l.path)
		}
		if err := l.f.Truncate(0); err != nil {
			return info, err
		}
		if _, err := l.f.WriteAt(magic, 0); err != nil {
			return info, err
		}
		if err := l.f.Sync(); err != nil {
			return info, err
		}
		// Make the new directory entry durable too, or the file can vanish.
		if err := syncDir(filepath.Dir(l.path)); err != nil {
			return info, err
		}
		info.TruncatedBytes = size
		l.size = m
		return info, nil
	}

	head := make([]byte, m)
	if _, err := l.f.ReadAt(head, 0); err != nil {
		return info, err
	}
	if !bytes.Equal(head, magic) {
		return info, fmt.Errorf("%w: %s has the wrong file type", ErrCorrupt, l.path)
	}

	valid, n, damaged, err := l.scan(io.NewSectionReader(l.f, m, size-m), m, size, replay)
	info.Records = n
	if err != nil {
		return info, err
	}
	if damaged {
		zero, err := allZero(l.f, valid, size)
		if err != nil {
			return info, err
		}
		if !zero {
			return info, fmt.Errorf("%w: bad record at offset %d with data after it (file size %d)", ErrCorrupt, valid, size)
		}
	}
	if valid < size {
		if err := l.f.Truncate(valid); err != nil {
			return info, err
		}
		if err := l.f.Sync(); err != nil {
			return info, err
		}
		info.TruncatedBytes = size - valid
	}
	l.size = valid
	return info, nil
}

// scan reads frames from r, which starts at file offset start of a file of
// the given size, and passes each body to replay. It returns the offset just
// past the last good frame. damaged reports a bad frame that does not reach
// EOF; whether that is a zero-filled tail or real corruption is the caller's
// call. A bad frame that reaches EOF is a torn write and is simply not counted.
func (l *Log) scan(r io.Reader, start, size int64, replay func([]byte) error) (valid int64, n int, damaged bool, err error) {
	br := bufio.NewReaderSize(r, 64<<10)
	le := binary.LittleEndian
	var hdr [HeaderSize]byte
	var body []byte
	off := start
	for off < size {
		if size-off < HeaderSize {
			return off, n, false, nil // torn header
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return off, n, false, err
		}
		length := int64(le.Uint32(hdr[:4]))
		end := off + HeaderSize + length
		if length < int64(l.fmt.MinBody) || length > int64(l.fmt.MaxBody) {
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
		if err := replay(body); err != nil {
			return off, n, false, fmt.Errorf("%w: offset %d: %v", ErrCorrupt, off, err)
		}
		n++
		off = end
	}
	return off, n, false, nil
}

// Append writes one record and fsyncs it. On error the log may hold a partial
// frame; the caller must stop writing and reopen (which truncates it).
func (l *Log) Append(body []byte) error {
	if len(body) < l.fmt.MinBody || len(body) > l.fmt.MaxBody {
		return fmt.Errorf("wal: body of %d bytes outside [%d, %d]", len(body), l.fmt.MinBody, l.fmt.MaxBody)
	}
	buf := appendFrame(l.buf[:0], body)
	if cap(buf) <= 1<<20 {
		l.buf = buf // reuse small buffers; let big ones be collected
	}
	if _, err := l.f.WriteAt(buf, l.size); err != nil {
		_ = l.f.Truncate(l.size) // best effort
		return err
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.size += int64(len(buf))
	return nil
}

// Replace atomically swaps the log's contents for bodies: write a new file,
// fsync it, rename it over the log, fsync the directory.
//
// A crash at any point leaves either the complete old log or the complete new
// one. If an error is returned with fatal == false, the old log is still in
// use and nothing changed. fatal == true means the rename happened but could
// not be made durable, so which file survives a crash is unknown and the
// caller must stop writing.
func (l *Log) Replace(bodies [][]byte) (fatal bool, err error) {
	tmp := l.path + replaceSuffix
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
	size := int64(len(l.fmt.Magic))
	if _, err := bw.Write(l.fmt.Magic); err != nil {
		return abort(err)
	}
	var buf []byte
	for _, b := range bodies {
		if len(b) < l.fmt.MinBody || len(b) > l.fmt.MaxBody {
			return abort(fmt.Errorf("wal: body of %d bytes outside [%d, %d]", len(b), l.fmt.MinBody, l.fmt.MaxBody))
		}
		buf = appendFrame(buf[:0], b)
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
	if err := os.Rename(tmp, l.path); err != nil {
		return abort(err)
	}

	// The new file is now the log. Keep its descriptor (opened read-write) for
	// future appends; the old descriptor points at an unlinked file.
	old := l.f
	l.f, l.size = f, size
	old.Close()
	if err := syncDir(filepath.Dir(l.path)); err != nil {
		return true, err
	}
	return false, nil
}

// Size reports the log's current size in bytes.
func (l *Log) Size() int64 { return l.size }

// Close closes the log file.
func (l *Log) Close() error { return l.f.Close() }

func frameCRC(lenBytes, body []byte) uint32 {
	return crc32.Update(crc32.Update(0, crcTable, lenBytes), crcTable, body)
}

func appendFrame(dst, body []byte) []byte {
	le := binary.LittleEndian
	var hdr [HeaderSize]byte
	le.PutUint32(hdr[:4], uint32(len(body)))
	le.PutUint32(hdr[4:], frameCRC(hdr[:4], body))
	dst = append(dst, hdr[:]...)
	return append(dst, body...)
}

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
