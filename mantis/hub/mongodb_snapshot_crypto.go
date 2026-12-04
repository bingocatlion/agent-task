// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/binary"
	"errors"
	"io"

	"mantis.local/mantis/hub/storage"
)

const mongoSnapshotChunk = 1 << 20
const mongoChunkScope = "mantis/mongodb/backup/database/v1"

type mongoSnapshotSealer struct {
	ctx  context.Context
	dst  io.Writer
	keys *storage.ContentKeyring
	next uint64
}

func (w *mongoSnapshotSealer) Write(p []byte) (int, error) {
	var written int
	for len(p) > 0 {
		if err := w.ctx.Err(); err != nil {
			return written, err
		}
		size := min(len(p), mongoSnapshotChunk)
		chunk, err := w.keys.Seal(mongoChunkScope, mongoBackupSubject, mongoChunkBinding(w.next), p[:size])
		if err != nil {
			return written, err
		}
		if err := binary.Write(w.dst, binary.BigEndian, uint32(len(chunk))); err != nil {
			return written, err
		}
		if _, err := w.dst.Write(chunk); err != nil {
			return written, err
		}
		w.next++
		written += size
		p = p[size:]
	}
	return written, nil
}

func decryptMongoSnapshot(ctx context.Context, keys *storage.ContentKeyring, dst io.Writer, src io.Reader) error {
	for index := uint64(0); ; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var size uint32
		if err := binary.Read(src, binary.BigEndian, &size); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		if size == 0 || size > mongoSnapshotChunk+128 {
			return errors.New("invalid MongoDB backup chunk size")
		}
		chunk := make([]byte, size)
		if _, err := io.ReadFull(src, chunk); err != nil {
			return err
		}
		plain, err := keys.Open(mongoChunkScope, mongoBackupSubject, mongoChunkBinding(index), chunk)
		if err != nil || len(plain) == 0 || len(plain) > mongoSnapshotChunk {
			return errors.New("MongoDB backup chunk authentication failed")
		}
		_, err = dst.Write(plain)
		clear(plain)
		if err != nil {
			return err
		}
	}
}

func mongoChunkBinding(index uint64) []byte {
	var position [8]byte
	binary.BigEndian.PutUint64(position[:], index)
	return position[:]
}
