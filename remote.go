// SPDX-FileCopyrightText: 2026 Kai Ole Hartwig
// SPDX-License-Identifier: MIT

package s3cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.uber.org/zap"
)

// remoteFile reads an object that is not kept on disk. Seeking costs nothing;
// the first Read after a seek opens a ranged GET at the current offset. That
// is what http.ServeContent needs: it seeks to the end and back for the size,
// then reads one range.
type remoteFile struct {
	c    *cache
	etag string
	info fileInfo

	pos    int64
	body   io.ReadCloser
	cancel context.CancelFunc
	resume bool // the last Read made progress, so a broken stream is reopened
}

func newRemoteFile(c *cache, etag string, info fileInfo) *remoteFile {
	return &remoteFile{c: c, etag: etag, info: info}
}

func (f *remoteFile) Stat() (fs.FileInfo, error) { return f.info, nil }

func (f *remoteFile) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if f.pos >= f.info.size {
			return 0, io.EOF
		}
		if f.body == nil {
			if err := f.openAt(f.pos); err != nil {
				return 0, err
			}
		}
		n, err := f.body.Read(p)
		f.pos += int64(n)
		if n > 0 {
			f.resume = true
			if err != nil {
				f.closeBody()
			}
			return n, nil
		}
		if err == nil {
			return 0, nil
		}
		// The stream ended before the object did, typically because S3 closed
		// a connection that a slow client left idle. Go on where it stopped,
		// but only if the last stream delivered anything.
		f.closeBody()
		if !f.resume {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, fmt.Errorf("s3cache: stream %s: %w", f.info.name, err)
		}
		f.resume = false
	}
}

func (f *remoteFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += f.pos
	case io.SeekEnd:
		offset += f.info.size
	default:
		return 0, &fs.PathError{Op: "seek", Path: f.info.name, Err: fs.ErrInvalid}
	}
	if offset < 0 {
		return 0, &fs.PathError{Op: "seek", Path: f.info.name, Err: fs.ErrInvalid}
	}
	if offset != f.pos {
		f.closeBody()
		f.pos = offset
	}
	return offset, nil
}

func (f *remoteFile) Close() error {
	f.closeBody()
	return nil
}

// openAt starts a GET at offset. If-Match pins the version Stat described: an
// object replaced in the meantime fails the read instead of mixing two bodies.
func (f *remoteFile) openAt(offset int64) error {
	in := &s3.GetObjectInput{
		Bucket: aws.String(f.c.opts.bucket),
		Key:    aws.String(f.c.opts.prefix + f.info.name),
	}
	if offset > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	if f.etag != "" {
		in.IfMatch = aws.String(f.etag)
	}
	// No deadline: a large object takes as long as the client takes. The
	// transport bounds the wait for the response headers, Close ends the rest.
	ctx, cancel := context.WithCancel(context.Background())
	out, err := f.c.opts.client.GetObject(ctx, in)
	if err != nil {
		cancel()
		// Whatever is wrong (replaced object, 412), do not describe the object
		// from the index again; the next request asks S3.
		f.c.forget(f.info.name)
		f.c.opts.logger.Error("s3cache: stream failed", zap.String("key", f.info.name), zap.Error(err))
		return fmt.Errorf("s3cache: stream %s: %w", f.info.name, err)
	}
	f.body, f.cancel = out.Body, cancel
	return nil
}

func (f *remoteFile) closeBody() {
	if f.body == nil {
		return
	}
	f.cancel()
	_ = f.body.Close()
	f.body, f.cancel = nil, nil
}
