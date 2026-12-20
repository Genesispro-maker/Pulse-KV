package main

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type Record struct {
	Term uint64
	key []byte
	value []byte
}

type WAL struct {
	mu sync.Mutex
	dir string
	file *os.File
	segmentID uint64
	currentSize int64
	maxSegmentsize int64
}


func (w *WAL) encode(rec Record) []byte {
	totalLen := 20 + len(rec.key) + len(rec.value)
	buf := make([]byte, totalLen)
	binary.BigEndian.PutUint64(buf[4:12], rec.Term)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(rec.key)))
	binary.BigEndian.PutUint32(buf[16:20], uint32(len(rec.value)))

	copy(buf[20:], rec.key)
    copy(buf[20+len(rec.key):], rec.value)

	hash := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], hash)

	return buf
}

func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	buf := w.encode(rec)

	n, err := w.file.Write(buf)

	if err != nil {
		return err
	}

	w.currentSize += int64(n)

	if err := w.file.Sync(); err != nil {
		return err
	}

	if w.currentSize >= w.maxSegmentsize {
		w.rotate()
	}

	return err
}

func (w *WAL) rotate() error {
	if err := w.file.Sync(); err != nil {
		return err
	}

	nextId := w.segmentID + 1
	name := fmt.Sprintf("%06d.wal", nextId)
	path := filepath.Join(w.dir, name)

	newFile, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)

	if err != nil {
		return err
	}

	if err := w.file.Close(); err != nil {
		_ = newFile.Close()
		return err
	}

	w.file = newFile
	w.segmentID = nextId
	w.currentSize = 0

	return nil
}

func (w* WAL) Recover() ([]Record, error){
	w.mu.Lock()
	defer w.mu.Unlock()

	files, err := filepath.Glob(filepath.Join(w.dir, "*.wal"))

	if err != nil {
		return nil, err
	}

	var records []Record

	for i, path := range files {
		lastSegment := (i == len(files)-1)

		f, err := os.OpenFile(path, os.O_RDWR, 0644)

		if err != nil {
			return nil, err
		}

		info, err := f.Stat()

		if err != nil {
			f.Close()
			return nil, err
		}

		fileSize := info.Size()

		var offset int64
		var hdr [20]byte	

		for {
			_, err := io.ReadFull(f, hdr[:])

			if err == io.EOF{
				break
			}

			if err == io.ErrUnexpectedEOF {
				if !lastSegment {
					f.Close()
					return nil, err
				}

				if err := f.Truncate(offset); err != nil {
					f.Close()
					return nil, err
				}

				break
			}

			if err != nil {
				f.Close()
				return nil, err
			}

			checksum := binary.BigEndian.Uint32(hdr[0:4])
			term := binary.BigEndian.Uint64(hdr[4:12])
			keyLen := binary.BigEndian.Uint32(hdr[12:16])
			valLen := binary.BigEndian.Uint32(hdr[16:20])

			payloadLen := int64(keyLen) + int64(valLen)

			if offset+20+payloadLen > fileSize {
				if !lastSegment {
					f.Close()
					return nil, err
				}

				if err := f.Truncate(offset); err != nil {
					f.Close()
					return nil, err
				}

				break
			}

			payload := make([]byte, payloadLen)

			if _, err := io.ReadFull(f, payload); err != nil {
				f.Close()
				return nil, err
			}

			h := crc32.NewIEEE()
			h.Write(hdr[4:20])
			h.Write(payload)

			if h.Sum32() != checksum {
				if lastSegment && offset+20+payloadLen == fileSize {
					if err := f.Truncate(offset); err != nil {
						f.Close()
						return nil, err
					}

					break
				}

				f.Close()
				return nil, err
			}

			records = append(records, Record{
				Term: term,
				key: payload[:keyLen],
				value: payload[keyLen:],
			})

			offset += 20 + payloadLen
		}

		if err := f.Close(); err != nil {
			return nil, err
		}
	}

	return records, nil
}