// SPDX-FileCopyrightText: 2026 Kai Ole Hartwig
// SPDX-License-Identifier: MIT

package s3cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// objectGetter is the slice of the S3 client the cache needs. It exists so
// tests can count calls without a network.
type objectGetter interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type cacheOptions struct {
	dir             string
	maxSize         int64
	maxObject       int64 // largest object kept on disk; <= 0 means maxSize
	revalidateAfter time.Duration
	negativeTTL     time.Duration
	maxNegative     int // bound on remembered misses; <= 0 means DefaultNegativeMaxEntries
	bucket          string
	prefix          string
	client          objectGetter
	logger          *zap.Logger
	now             func() time.Time // tests override
}

// entry is one cached key. A positive entry has a body file on disk, or no
// path at all when the object is streamed from S3 instead of kept (see
// remote.go); a negative entry remembers a 404.
type entry struct {
	key       string
	path      string // body file; empty for negative and streamed entries
	etag      string
	size      int64 // size of the object, on disk or not
	retry     bool  // streamed only because storing failed: try again once stale
	modTime   time.Time
	fetchedAt time.Time // last time S3 confirmed this state (200 or 304)
	negative  bool
	elem      *list.Element // position in lru (positive) or neg (negative)
}

// onDisk is what the entry occupies in the cache directory.
func (e *entry) onDisk() int64 {
	if e.path == "" {
		return 0
	}
	return e.size
}

// maxKeyLength is S3's own limit on an object key, prefix included. A longer
// name cannot exist in the bucket, so it is refused before S3 is asked and
// never enters the index.
const maxKeyLength = 1024

type cache struct {
	opts cacheOptions
	now  func() time.Time

	mu      sync.Mutex
	entries map[string]*entry
	lru     *list.List // positive entries, front = most recently used
	neg     *list.List // negative entries, front = most recently fetched
	size    int64      // bytes of the indexed body files

	// reserved is the size of the downloads in flight. size + reserved never
	// exceeds maxSize, so temp files count against the bound as well.
	reserved int64

	group singleflight.Group
}

func newCache(o cacheOptions) (*cache, error) {
	if o.now == nil {
		o.now = time.Now
	}
	if o.logger == nil {
		o.logger = zap.NewNop()
	}
	if o.maxNegative <= 0 {
		o.maxNegative = DefaultNegativeMaxEntries
	}
	if o.maxObject <= 0 || o.maxObject > o.maxSize {
		o.maxObject = o.maxSize
	}
	if err := os.MkdirAll(o.dir, 0o700); err != nil {
		return nil, fmt.Errorf("create cache dir %s: %w", o.dir, err)
	}
	// The index starts empty, so whatever is on disk is unreachable; drop it
	// rather than leak it. The directory is private to this module.
	dents, err := os.ReadDir(o.dir)
	if err != nil {
		return nil, fmt.Errorf("read cache dir %s: %w", o.dir, err)
	}
	for _, d := range dents {
		_ = os.RemoveAll(filepath.Join(o.dir, d.Name()))
	}
	return &cache{
		opts:    o,
		now:     o.now,
		entries: make(map[string]*entry),
		lru:     list.New(),
		neg:     list.New(),
	}, nil
}

// dirInfo is the synthetic FileInfo for the root. file_server only ever
// asks for it when the request path is empty, which our handle never
// produces, but fs.FS demands that "." opens.
type dirInfo struct{ name string }

func (d dirInfo) Name() string       { return d.name }
func (d dirInfo) Size() int64        { return 0 }
func (d dirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o555 }
func (d dirInfo) ModTime() time.Time { return time.Time{} }
func (d dirInfo) IsDir() bool        { return true }
func (d dirInfo) Sys() any           { return nil }

type dirFile struct{ info dirInfo }

func (d *dirFile) Stat() (fs.FileInfo, error) { return d.info, nil }
func (d *dirFile) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: d.info.name, Err: errors.New("is a directory")}
}
func (d *dirFile) Close() error                       { return nil }
func (d *dirFile) ReadDir(int) ([]fs.DirEntry, error) { return nil, nil }

// fileInfo is what Stat returns for a cached object. ModTime is the
// object's Last-Modified, so Caddy's ETag (mtime + size) and Last-Modified
// header follow the object, not the cache file.
type fileInfo struct {
	name    string
	size    int64
	modTime time.Time
}

func (fi fileInfo) Name() string       { return path.Base(fi.name) }
func (fi fileInfo) Size() int64        { return fi.size }
func (fi fileInfo) Mode() fs.FileMode  { return 0o444 }
func (fi fileInfo) ModTime() time.Time { return fi.modTime }
func (fi fileInfo) IsDir() bool        { return false }
func (fi fileInfo) Sys() any           { return nil }

// file wraps the cache body on disk. Seek and ReadAt are local, which is the
// whole point: http.ServeContent can seek to the end and back for free.
type file struct {
	*os.File
	info fileInfo
}

func (f *file) Stat() (fs.FileInfo, error) { return f.info, nil }

func (c *cache) stat(name string) (fs.FileInfo, error) {
	if name == "." {
		return dirInfo{name: "."}, nil
	}
	e, err := c.lookup(name)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return fileInfo{name: name, size: e.size, modTime: e.modTime}, nil
}

// pathError wraps the filesystem's own verdicts (not found, invalid name)
// the way fs.FS callers expect. An upstream failure is returned bare: Caddy's
// file_server turns any *fs.PathError it does not recognise into a 400, and
// an unreachable S3 is the server's problem, not the client's -- bare, it
// becomes a 500 (Stat) or a 503 with Retry-After (Open).
func pathError(op, name string, err error) error {
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrInvalid) || errors.Is(err, fs.ErrPermission) {
		return &fs.PathError{Op: op, Path: name, Err: err}
	}
	return err
}

func (c *cache) open(name string) (fs.File, error) {
	if name == "." {
		return &dirFile{info: dirInfo{name: "."}}, nil
	}
	e, err := c.lookup(name)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	f, err := c.openEntry(e)
	if err != nil {
		// Evicted between lookup and open: a narrow race. Fetch again once.
		c.forget(name)
		e, err = c.lookup(name)
		if err != nil {
			return nil, pathError("open", name, err)
		}
		f, err = c.openEntry(e)
		if err != nil {
			return nil, &fs.PathError{Op: "open", Path: name, Err: err}
		}
	}
	return f, nil
}

func (c *cache) openEntry(e *entry) (fs.File, error) {
	info := fileInfo{name: e.key, size: e.size, modTime: e.modTime}
	if e.path == "" {
		return newRemoteFile(c, e.etag, info), nil
	}
	fh, err := os.Open(e.path)
	if err != nil {
		return nil, err
	}
	return &file{File: fh, info: info}, nil
}

// validName reports whether name can be an object this module serves. A
// control character is legal in fs.ValidPath and in no media file name; it is
// refused here so that it costs neither an S3 request nor a log line.
func (c *cache) validName(name string) bool {
	return fs.ValidPath(name) &&
		!strings.HasSuffix(name, "/") &&
		len(c.opts.prefix)+len(name) <= maxKeyLength &&
		!strings.ContainsFunc(name, unicode.IsControl)
}

// lookup returns a fresh positive entry for name, fetching or revalidating
// as needed. Concurrent callers for the same key share one S3 request.
func (c *cache) lookup(name string) (*entry, error) {
	if !c.validName(name) {
		return nil, fs.ErrInvalid
	}
	now := c.now()

	c.mu.Lock()
	e, ok := c.entries[name]
	if ok {
		if e.negative {
			// Negatives stay in fetch order, so the back of neg is always the
			// oldest and the sweep can stop at the first fresh one.
			if now.Sub(e.fetchedAt) < c.opts.negativeTTL {
				c.mu.Unlock()
				return nil, fs.ErrNotExist
			}
		} else {
			c.lru.MoveToFront(e.elem)
			if now.Sub(e.fetchedAt) < c.opts.revalidateAfter {
				c.mu.Unlock()
				return e, nil
			}
		}
	}
	c.mu.Unlock()

	v, err, _ := c.group.Do(name, func() (any, error) {
		return c.fetch(name)
	})
	if err != nil {
		return nil, err
	}
	return v.(*entry), nil
}

// fetch performs one (conditional) GET and updates the index.
func (c *cache) fetch(name string) (*entry, error) {
	c.mu.Lock()
	prev := c.entries[name]
	var etag string
	if prev != nil && !prev.negative && !prev.retry {
		etag = prev.etag
	}
	c.mu.Unlock()

	in := &s3.GetObjectInput{
		Bucket: aws.String(c.opts.bucket),
		Key:    aws.String(c.opts.prefix + name),
	}
	if etag != "" {
		in.IfNoneMatch = aws.String(etag)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	started := time.Now()
	out, err := c.opts.client.GetObject(ctx, in)
	now := c.now()

	c.opts.logger.Debug("s3cache fetch",
		zap.String("key", name),
		zap.Bool("conditional", etag != ""),
		zap.String("result", fetchResult(err)),
		zap.Duration("took", time.Since(started)))

	switch {
	case err == nil:
		defer out.Body.Close()
		return c.store(name, out, now)

	case isNotModified(err):
		c.mu.Lock()
		defer c.mu.Unlock()
		if prev == nil || prev.negative {
			// Cannot happen without a prior positive entry; treat as miss.
			return nil, fs.ErrNotExist
		}
		prev.fetchedAt = now
		return prev, nil

	case isNotFound(err):
		c.mu.Lock()
		defer c.mu.Unlock()
		c.removeLocked(name)
		c.sweepNegativesLocked(now)
		e := &entry{key: name, negative: true, fetchedAt: now}
		e.elem = c.neg.PushFront(e)
		c.entries[name] = e
		for c.neg.Len() > c.opts.maxNegative {
			c.removeLocked(c.neg.Back().Value.(*entry).key)
		}
		return nil, fs.ErrNotExist

	default:
		// S3 unreachable or denied. Serve a stale copy if there is one; the
		// alternative is an error page for an object we actually have.
		c.mu.Lock()
		defer c.mu.Unlock()
		if prev != nil && !prev.negative {
			c.opts.logger.Warn("s3cache: revalidation failed, serving stale",
				zap.String("key", name), zap.Error(err))
			return prev, nil
		}
		c.opts.logger.Error("s3cache: fetch failed", zap.String("key", name), zap.Error(err))
		return nil, fmt.Errorf("s3cache: get %s: %w", name, err)
	}
}

// store puts a 200 response into the cache directory and indexes it. Room for
// the body is reserved before the first byte is written. An object that must
// not or cannot be kept is described by an entry without a body file, and its
// readers stream it from S3.
func (c *cache) store(name string, out *s3.GetObjectOutput, now time.Time) (*entry, error) {
	if out.ContentLength == nil {
		return nil, fmt.Errorf("s3cache: get %s: response without Content-Length", name)
	}
	e := &entry{
		key:       name,
		etag:      aws.ToString(out.ETag),
		size:      *out.ContentLength,
		modTime:   now,
		fetchedAt: now,
	}
	if out.LastModified != nil {
		e.modTime = *out.LastModified
	}

	if e.size > c.opts.maxObject {
		c.opts.logger.Debug("s3cache: object above the size limit, streaming it",
			zap.String("key", name), zap.Int64("size", e.size))
		c.index(e)
		return e, nil
	}
	if !c.reserve(e.size) {
		// Other downloads hold the room. Stream this one and leave the index
		// without it, so the next request can cache it.
		c.forget(name)
		return e, nil
	}
	defer c.release(e.size)

	tmpName, err := c.download(name, out.Body, e.size)
	if err == nil {
		if err = c.place(e, tmpName); err == nil {
			return e, nil
		}
		_ = os.Remove(tmpName)
	}
	if errors.Is(err, errUpstream) {
		return nil, err
	}
	// The local disk failed, not S3. Remember that, so a broken cache costs
	// one download and not one per request, and serve the object from S3.
	c.opts.logger.Error("s3cache: store failed, streaming the object", zap.String("key", name), zap.Error(err))
	e.retry = true
	c.index(e)
	return e, nil
}

// errUpstream marks a download that S3 or the network broke off.
var errUpstream = errors.New("incomplete download")

// download writes body into a temp file and checks its length.
func (c *cache) download(name string, body io.Reader, size int64) (string, error) {
	tmp, err := os.CreateTemp(c.opts.dir, "incoming-*")
	if err != nil {
		return "", fmt.Errorf("s3cache: temp file: %w", err)
	}
	src := &upstreamReader{r: io.LimitReader(body, size+1)}
	n, err := io.Copy(tmp, src)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	switch {
	case src.err != nil:
		err = fmt.Errorf("s3cache: download %s: %w: %w", name, errUpstream, src.err)
	case err != nil:
		err = fmt.Errorf("s3cache: write %s: %w", name, err)
	case n != size:
		err = fmt.Errorf("s3cache: download %s: %w (%d of %d bytes)", name, errUpstream, n, size)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}
	return tmp.Name(), nil
}

// upstreamReader remembers a read error, which io.Copy would mix up with a
// write error of the local disk.
type upstreamReader struct {
	r   io.Reader
	err error
}

func (u *upstreamReader) Read(p []byte) (int, error) {
	n, err := u.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		u.err = err
	}
	return n, err
}

// place moves a finished download to its final name and indexes it. Both
// happen under the lock: an eviction of the previous copy in between would
// remove the file just placed, because the two share a name.
func (c *cache) place(e *entry, tmpName string) error {
	final := filepath.Join(c.opts.dir, keyFilename(e.key))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := os.Rename(tmpName, final); err != nil {
		return fmt.Errorf("s3cache: place %s: %w", e.key, err)
	}
	if prev := c.entries[e.key]; prev != nil {
		c.unindexLocked(prev)
	}
	e.path = final
	c.indexLocked(e)
	return nil
}

// index records an entry that has no body file, dropping the previous one.
func (c *cache) index(e *entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeLocked(e.key)
	c.indexLocked(e)
}

func (c *cache) indexLocked(e *entry) {
	e.elem = c.lru.PushFront(e)
	c.entries[e.key] = e
	c.size += e.onDisk()
}

// reserve makes room for n more bytes, evicting least recently used bodies.
// It reports false, and evicts nothing, when the downloads in flight already
// hold too much of the bound.
func (c *cache) reserve(n int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reserved+n > c.opts.maxSize {
		return false
	}
	for back := c.lru.Back(); back != nil && c.size+c.reserved+n > c.opts.maxSize; {
		e := back.Value.(*entry)
		back = back.Prev()
		if e.path != "" {
			c.removeLocked(e.key)
		}
	}
	c.reserved += n
	return true
}

func (c *cache) release(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reserved -= n
}

func (c *cache) removeLocked(name string) {
	e, ok := c.entries[name]
	if !ok {
		return
	}
	c.unindexLocked(e)
	if e.path != "" {
		// Open handles keep reading the unlinked inode.
		_ = os.Remove(e.path)
	}
}

// unindexLocked forgets an entry and leaves its body file alone.
func (c *cache) unindexLocked(e *entry) {
	delete(c.entries, e.key)
	if e.negative {
		c.neg.Remove(e.elem)
		return
	}
	c.lru.Remove(e.elem)
	c.size -= e.onDisk()
}

// sweepNegatives drops every negative entry older than negative_ttl. The
// module runs it on a timer, so an idle process does not keep the day's
// misses; inserts run it as well.
func (c *cache) sweepNegatives() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweepNegativesLocked(c.now())
}

func (c *cache) sweepNegativesLocked(now time.Time) {
	for back := c.neg.Back(); back != nil; back = c.neg.Back() {
		e := back.Value.(*entry)
		if now.Sub(e.fetchedAt) < c.opts.negativeTTL {
			return
		}
		c.removeLocked(e.key)
	}
}

func (c *cache) forget(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeLocked(name)
}

// stats is a snapshot for tests and logs.
func (c *cache) stats() (entries int, size int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.size
}

// keyFilename names the body file by hash alone. Nothing of the key reaches
// the filesystem; the content type comes from the requested name.
func keyFilename(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// fetchResult names the outcome of one GetObject for the debug log.
func fetchResult(err error) string {
	switch {
	case err == nil:
		return "200"
	case isNotModified(err):
		return "304"
	case isNotFound(err):
		return "404"
	default:
		return "error"
	}
}

func isNotModified(err error) bool {
	var re *awshttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == 304
}

func isNotFound(err error) bool {
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == 404 {
		return true
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return true
		}
	}
	return false
}
