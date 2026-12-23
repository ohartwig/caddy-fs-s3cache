// SPDX-FileCopyrightText: 2026 Kai Ole Hartwig
// SPDX-License-Identifier: MIT

package s3cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func bodyOf(n int) string {
	var b strings.Builder
	for i := 0; b.Len() < n; i++ {
		fmt.Fprintf(&b, "%d,", i)
	}
	return b.String()[:n]
}

func dirBytes(t *testing.T, dir string) (files int, size int64) {
	t.Helper()
	dents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range dents {
		// A file may vanish between ReadDir and Info; that is an eviction.
		if info, err := d.Info(); err == nil {
			files++
			size += info.Size()
		}
	}
	return files, size
}

// An object above the limit is served in full and never touches the disk.
func TestOversizeObjectIsStreamedNotKept(t *testing.T) {
	f := newFakeS3(t)
	want := bodyOf(10_000)
	f.put("big.bin", want)
	f.put("small.txt", "small")
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, func(o *cacheOptions) { o.maxSize = 1000 })
	fsys := fsysAdapter{c}

	readAll(t, fsys, "small.txt")
	info, err := fsys.Stat("big.bin")
	if err != nil || info.Size() != 10_000 {
		t.Fatalf("stat: %v %v", info, err)
	}
	if got := readAll(t, fsys, "big.bin"); got != want {
		t.Fatalf("body differs, %d bytes", len(got))
	}
	if n := f.count("GET", "big.bin"); n != 2 {
		t.Fatalf("one GET to learn the size and one to read, got %d", n)
	}
	if _, size := c.stats(); size != 5 {
		t.Fatalf("only small.txt may be on disk, indexed %d bytes", size)
	}
	if files, size := dirBytes(t, c.opts.dir); files != 1 || size != 5 {
		t.Fatalf("cache dir holds %d files, %d bytes", files, size)
	}
	readAll(t, fsys, "small.txt")
	if f.count("GET", "small.txt") != 1 {
		t.Fatal("an oversize object must not evict anything")
	}
}

// What http.ServeContent does for a range request on a streamed object.
func TestStreamedObjectSeeks(t *testing.T) {
	f := newFakeS3(t)
	want := bodyOf(5000)
	f.put("video.mp4", want)
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, func(o *cacheOptions) { o.maxObject = 100 })
	fh, err := c.open("video.mp4")
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	s := fh.(io.ReadSeeker)
	before := f.count("GET", "video.mp4")
	if n, err := s.Seek(0, io.SeekEnd); err != nil || n != 5000 {
		t.Fatalf("seek end: %d %v", n, err)
	}
	if n, err := s.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read at the end: %d %v", n, err)
	}
	if n, err := s.Seek(4000, io.SeekStart); err != nil || n != 4000 {
		t.Fatalf("seek: %d %v", n, err)
	}
	if f.count("GET", "video.mp4") != before {
		t.Fatal("seeking must not ask S3")
	}
	if b, err := io.ReadAll(s); err != nil || string(b) != want[4000:] {
		t.Fatalf("range body: %d bytes, %v", len(b), err)
	}
	if f.count("GET", "video.mp4") != before+1 {
		t.Fatal("one range costs one GET")
	}
	if _, err := s.Seek(-1, io.SeekStart); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("negative offset: %v", err)
	}
	if n, err := s.Seek(-10, io.SeekCurrent); err != nil || n != 4990 {
		t.Fatalf("relative seek: %d %v", n, err)
	}
	if _, err := s.Seek(0, 9); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("unknown whence: %v", err)
	}
}

// A stream that breaks off is resumed where it stopped, and an object that
// was replaced in the meantime is an error, never a mix of two versions.
func TestStreamResumesAndPinsTheVersion(t *testing.T) {
	f := newFakeS3(t)
	want := bodyOf(5000)
	f.put("v.mp4", want)
	clk := &clock{t: time.Unix(1_800_000_000, 0)}
	c := newTestCache(t, f, clk, func(o *cacheOptions) { o.maxObject = 100 })
	fsys := fsysAdapter{c}

	f.cut.Store(1500)
	if got := readAll(t, fsys, "v.mp4"); got != want {
		t.Fatalf("resumed body differs, %d bytes", len(got))
	}
	f.cut.Store(0)

	fh, err := fsys.Open("v.mp4")
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	next := bodyOf(6000)
	f.put("v.mp4", next)
	if _, err := io.ReadAll(fh); err == nil {
		t.Fatal("reading a replaced object must fail")
	}
	if got := readAll(t, fsys, "v.mp4"); got != next {
		t.Fatal("the next request must serve the new version")
	}
}

// slowS3 holds every body back until released, so downloads overlap.
type slowS3 struct {
	objectGetter
	arrived chan struct{}
	gate    chan struct{}
}

func (s *slowS3) GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	out, err := s.objectGetter.GetObject(ctx, in, opts...)
	if err == nil {
		out.Body = gatedBody{out.Body, s.gate}
	}
	s.arrived <- struct{}{}
	return out, err
}

type gatedBody struct {
	io.ReadCloser
	gate chan struct{}
}

func (g gatedBody) Read(p []byte) (int, error) {
	n, err := g.ReadCloser.Read(p[:min(len(p), 100)])
	<-g.gate
	return n, err
}

// Downloads in flight count against the bound: eight cold objects of 500
// bytes never put more than 1 000 bytes into the directory.
func TestDownloadsInFlightStayWithinTheBound(t *testing.T) {
	f := newFakeS3(t)
	want := bodyOf(500)
	for i := range 8 {
		f.put(fmt.Sprintf("f%d.bin", i), want)
	}
	s := &slowS3{objectGetter: f.client(), arrived: make(chan struct{}, 64), gate: make(chan struct{})}
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, func(o *cacheOptions) {
		o.maxSize = 1000
		o.client = s
	})
	fsys := fsysAdapter{c}

	var peak atomic.Int64
	stop := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-stop:
				return
			default:
				_, n := dirBytes(t, c.opts.dir)
				peak.Store(max(peak.Load(), n))
			}
		}
	}()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			fh, err := fsys.Open(fmt.Sprintf("f%d.bin", i))
			if err != nil {
				t.Errorf("open: %v", err)
				return
			}
			defer fh.Close()
			if b, err := io.ReadAll(fh); err != nil || string(b) != want {
				t.Errorf("f%d: %d bytes, %v", i, len(b), err)
			}
		})
	}
	for range 8 {
		<-s.arrived
	}
	close(s.gate)
	wg.Wait()
	close(stop)
	<-watched

	if peak.Load() > 1000 {
		t.Fatalf("directory grew to %d bytes, bound is 1000", peak.Load())
	}
	if _, size := c.stats(); size > 1000 || c.reserved != 0 {
		t.Fatalf("size=%d reserved=%d", size, c.reserved)
	}
}

func TestControlCharactersAreRefusedWithoutS3(t *testing.T) {
	f := newFakeS3(t)
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, nil)
	for _, name := range []string{"a.\x00b", "a\nb.jpg", "a\x7f.jpg"} {
		_, err := c.stat(name)
		var pe *fs.PathError
		if !errors.As(err, &pe) || !errors.Is(err, fs.ErrInvalid) {
			t.Errorf("%q: %v", name, err)
		}
	}
	if f.total() != 0 {
		t.Fatalf("%d requests reached S3", f.total())
	}
}

func TestLongExtensionIsServedFromTheCache(t *testing.T) {
	f := newFakeS3(t)
	name := "a." + strings.Repeat("e", 300)
	f.put(name, "y")
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, nil)
	for range 2 {
		if readAll(t, fsysAdapter{c}, name) != "y" {
			t.Fatal("body")
		}
	}
	if n := f.count("GET", name); n != 1 {
		t.Fatalf("expected one GET, got %d", n)
	}
}

// A broken cache directory costs one download per interval, not one per
// request, and the object is still served.
func TestStoreFailureIsRememberedAndServed(t *testing.T) {
	f := newFakeS3(t)
	f.put("a.jpg", "body")
	clk := &clock{t: time.Unix(1_800_000_000, 0)}
	c := newTestCache(t, f, clk, nil)
	dir := c.opts.dir
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := c.stat("a.jpg"); err != nil {
			t.Fatal(err)
		}
	}
	if n := f.count("GET", "a.jpg"); n != 1 {
		t.Fatalf("expected one GET for two requests, got %d", n)
	}
	if readAll(t, fsysAdapter{c}, "a.jpg") != "body" {
		t.Fatal("the object must be served without the disk")
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	clk.advance(61 * time.Second)
	readAll(t, fsysAdapter{c}, "a.jpg")
	if _, size := c.stats(); size != 4 {
		t.Fatalf("storing must be tried again, indexed %d bytes", size)
	}
}

// A download S3 breaks off is an error and is not remembered.
func TestBrokenDownloadIsNotRemembered(t *testing.T) {
	f := newFakeS3(t)
	f.put("a.jpg", "0123456789")
	c := newTestCache(t, f, &clock{t: time.Unix(1_800_000_000, 0)}, nil)
	f.cut.Store(4)
	if _, err := c.stat("a.jpg"); !errors.Is(err, errUpstream) {
		t.Fatalf("expected an upstream error, got %v", err)
	}
	f.cut.Store(0)
	if readAll(t, fsysAdapter{c}, "a.jpg") != "0123456789" {
		t.Fatal("body")
	}
	if files, size := dirBytes(t, c.opts.dir); files != 1 || size != 10 {
		t.Fatalf("temp file left behind: %d files, %d bytes", files, size)
	}
}
