package preview

// Proof tests of the security review's H1 (the pre-release security review), ported from branch sr's core proofs to
// where images are decoded now: the person's worker, through this package. They need fixture files, named by
// SR_IMAGE (one image; SR_FIXTURES, a directory, is TestReviewFixtures') and SR_PROGRESSIVE (a progressive JPEG),
// and skip without them. The SR_PROOF gate is gone: F2 fixed H1.

import (
	"context"
	"errors"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// SR-H1 (memory): an image that passes the caps decodes within Budget (allocated and peak heap); any other is
// refused before a decoder runs. SR's shapes: 5792×5792 progressive JPEG (584 MiB in the old main process),
// progressive CMYK (898 MiB), interlaced PNG (386 MiB).
func TestSRImageDecodeStaysInBudget(t *testing.T) {
	path := os.Getenv("SR_IMAGE")
	if path == "" {
		t.Skip("SR_IMAGE names an image file")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: a test fixture named by the tester
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var peak atomic.Uint64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var ms runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			runtime.ReadMemStats(&ms)
			if ms.HeapInuse > peak.Load() {
				peak.Store(ms.HeapInuse)
			}
		}
	}()
	_, ierr := Image(context.Background(), data, 800)
	close(stop)
	<-done
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	alloc := after.TotalAlloc - before.TotalAlloc
	var grew uint64
	if p := peak.Load(); p > before.HeapInuse {
		grew = p - before.HeapInuse
	}
	t.Logf("%d bytes of image: err=%v; allocated %d MiB, peak heap growth %d MiB (Budget %d MiB)",
		len(data), ierr, alloc>>20, grew>>20, Budget>>20)
	switch {
	case ierr != nil && !errors.Is(ierr, ErrTooLarge):
		t.Errorf("not refused as too large: %v", ierr)
	case alloc > Budget || grew > Budget:
		t.Errorf("decoding took %d MiB (peak %d MiB), more than the %d MiB budget", alloc>>20, grew>>20, Budget>>20)
	}
}

// SR-H1 (CPU): a progressive JPEG inside the size caps with its last scan repeated 2,000 times (20.6 s in the old
// main process) is refused or done quickly.
func TestSRJPEGScansAreBounded(t *testing.T) {
	path := os.Getenv("SR_PROGRESSIVE")
	if path == "" {
		t.Skip("SR_PROGRESSIVE names a progressive JPEG")
	}
	src, err := os.ReadFile(path) //nolint:gosec // G304: a test fixture named by the tester
	if err != nil {
		t.Fatal(err)
	}
	data := repeatLastScan(t, src, 2000)
	start := time.Now()
	_, ierr := Image(context.Background(), data, 800)
	took := time.Since(start)
	t.Logf("%d bytes, its last scan repeated 2000 times: err=%v in %v", len(data), ierr, took.Round(time.Millisecond))
	if ierr == nil && took > 2*time.Second {
		t.Errorf("a %d KB JPEG kept the decoder busy for %v", len(data)>>10, took.Round(time.Millisecond))
	}
	if !errors.Is(ierr, ErrTooLarge) {
		t.Errorf("2000 more scans not refused: %v", ierr)
	}
}
