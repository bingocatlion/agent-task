// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"errors"
	"io"
)

const ArtifactChunkBytes = 4 << 20

// NewArtifactChunkReader serves one fixed-size chunk at a time. fetch must
// release its database connection before returning the bytes to the client.
func NewArtifactChunkReader(size int64, fetch func(sequence int64) ([]byte, error)) io.ReadSeekCloser {
	return &artifactChunkReader{size: size, fetch: fetch}
}

type artifactChunkReader struct {
	fetch    func(int64) ([]byte, error)
	size     int64
	position int64
	chunk    []byte
	closed   bool
}

func (r *artifactChunkReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.position == r.size {
		return 0, io.EOF
	}
	if len(r.chunk) == 0 {
		sequence := r.position / ArtifactChunkBytes
		data, err := r.fetch(sequence)
		if err != nil {
			return 0, err
		}
		if int64(len(data)) != min(ArtifactChunkBytes, r.size-sequence*ArtifactChunkBytes) {
			return 0, errors.New("invalid artifact chunk size")
		}
		r.chunk = data[r.position%ArtifactChunkBytes:]
	}
	n := copy(p, r.chunk)
	r.chunk = r.chunk[n:]
	r.position += int64(n)
	return n, nil
}

func (r *artifactChunkReader) Seek(offset int64, whence int) (int64, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = r.position
	case io.SeekEnd:
		base = r.size
	default:
		return 0, errors.New("invalid artifact seek origin")
	}
	if offset < -base || offset > r.size-base {
		return 0, errors.New("artifact seek outside file")
	}
	position := base + offset
	if position != r.position {
		r.chunk = nil
		r.position = position
	}
	return position, nil
}

func (r *artifactChunkReader) Close() error {
	r.closed = true
	r.chunk = nil
	return nil
}
