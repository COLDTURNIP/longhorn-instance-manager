package disk

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/sparse-tools/sparse"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"
)

const (
	testDiskUUID     = "disk-uuid-1"
	testEventTimeout = 5 * time.Second
)

func newEraseTestServer(t *testing.T) (*Server, chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	events := make(chan struct{}, 1)
	srv, err := NewServer(ctx, false, "", nil, false, events)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	return srv, events
}

// writeEraseItem writes an erase item of size bytes and returns its path.
func writeEraseItem(t *testing.T, diskPath, item string, size int) string {
	t.Helper()
	path := filepath.Join(diskPath, eraseFolderName, item)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, size), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func eraseStatus(t *testing.T, srv *Server, diskPath string) map[string]*rpc.DiskEraseDiskStatus {
	t.Helper()
	resp, err := srv.DiskEraseStatus(context.Background(), &rpc.DiskEraseStatusRequest{
		Disks: []*rpc.DiskEraseDisk{{DiskUuid: testDiskUUID, DiskPath: diskPath}},
	})
	if err != nil {
		t.Fatalf("DiskEraseStatus failed: %v", err)
	}
	return resp.Disks
}

func waitEraseEvent(t *testing.T, events chan struct{}) {
	t.Helper()
	select {
	case <-events:
	case <-time.After(testEventTimeout):
		t.Fatal("no erase event")
	}
}

func expectNoEraseEvent(t *testing.T, events chan struct{}, wait time.Duration) {
	t.Helper()
	select {
	case <-events:
		t.Fatal("unexpected erase event")
	case <-time.After(wait):
	}
}

// scanOnce makes the first call for the disk, waits for the end of the
// first scan, and returns the summary.
func scanOnce(t *testing.T, srv *Server, events chan struct{}, diskPath string) *rpc.DiskEraseDiskStatus {
	t.Helper()
	if disks := eraseStatus(t, srv, diskPath); len(disks) != 0 {
		t.Fatalf("summary before the end of the first scan: %v", disks)
	}
	waitEraseEvent(t, events)
	status, ok := eraseStatus(t, srv, diskPath)[testDiskUUID]
	if !ok {
		t.Fatal("no summary after the first scan")
	}
	return status
}

func TestDiskEraseStatusRejectsInvalidDisk(t *testing.T) {
	srv, _ := newEraseTestServer(t)
	for _, tc := range []struct {
		name     string
		disk     *rpc.DiskEraseDisk
		wantCode grpccodes.Code
	}{
		{name: "empty UUID", disk: &rpc.DiskEraseDisk{DiskUuid: "", DiskPath: "/var/lib/longhorn"}, wantCode: grpccodes.InvalidArgument},
		{name: "relative path", disk: &rpc.DiskEraseDisk{DiskUuid: testDiskUUID, DiskPath: "relative/path"}, wantCode: grpccodes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := srv.DiskEraseStatus(context.Background(), &rpc.DiskEraseStatusRequest{Disks: []*rpc.DiskEraseDisk{tc.disk}})
			if grpcstatus.Code(err) != tc.wantCode {
				t.Errorf("error code = %v, want %v", grpcstatus.Code(err), tc.wantCode)
			}
		})
	}
}

func TestDiskEraseStatusMissingDiskHasNoSummary(t *testing.T) {
	srv, events := newEraseTestServer(t)
	req := &rpc.DiskEraseStatusRequest{Disks: []*rpc.DiskEraseDisk{
		{DiskUuid: "missing-disk", DiskPath: filepath.Join(t.TempDir(), "missing")},
		{DiskUuid: testDiskUUID, DiskPath: t.TempDir()},
	}}
	if _, err := srv.DiskEraseStatus(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	// The scan of both disks ends before the event of the existing disk.
	waitEraseEvent(t, events)

	// A disk path that does not exist gives no summary, not zeros.
	resp, err := srv.DiskEraseStatus(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := resp.Disks["missing-disk"]; ok || len(resp.Disks) != 1 {
		t.Fatalf("summaries = %v, want only disk %v", resp.Disks, testDiskUUID)
	}
}

func TestDiskEraseStatusFailedScanDropsSummary(t *testing.T) {
	srv, events := newEraseTestServer(t)
	srv.eraseScanner.scanInterval = 50 * time.Millisecond
	diskPath := filepath.Join(t.TempDir(), "disk")
	if err := os.Mkdir(diskPath, 0700); err != nil {
		t.Fatal(err)
	}
	scanOnce(t, srv, events, diskPath)

	// A disk that the scanner cannot read loses its summary, so that it
	// does not show as clear.
	if err := os.RemoveAll(diskPath); err != nil {
		t.Fatal(err)
	}
	waitEraseEvent(t, events)
	if disks := eraseStatus(t, srv, diskPath); len(disks) != 0 {
		t.Fatalf("summary after a failed scan: %v", disks)
	}
}

func TestDiskEraseStatusWithoutEraseFolder(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()

	// The end of the first scan sends an event, also with a summary of zeros.
	status := scanOnce(t, srv, events, diskPath)
	if !proto.Equal(status, &rpc.DiskEraseDiskStatus{}) {
		t.Fatalf("summary = %v, want zeros", status)
	}
}

func TestDiskEraseStatusReadyItemsOldestFirst(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()

	// 12 items in two subdirectories. The UUIDv7 prefix gives the order.
	var want []string
	for i := range 12 {
		dir := []string{"pvc-a-r1", "pvc-b-r2"}[i%2]
		item := filepath.Join(dir, fmt.Sprintf("01a253ab-1c%02d-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s%d.img", i, i))
		writeEraseItem(t, diskPath, item, 4096)
		want = append(want, item)
	}

	status := scanOnce(t, srv, events, diskPath)
	if status.ItemCount != 12 || status.BlockedItemCount != 0 {
		t.Errorf("itemCount = %v, blockedItemCount = %v, want 12 and 0", status.ItemCount, status.BlockedItemCount)
	}
	if !reflect.DeepEqual(status.ReadyItems, want[:eraseReadyItemLimit]) {
		t.Errorf("readyItems = %v, want %v", status.ReadyItems, want[:eraseReadyItemLimit])
	}
}

func TestDiskEraseStatusOpenFileIsBlocked(t *testing.T) {
	srv, events := newEraseTestServer(t)
	srv.eraseScanner.scanInterval = 50 * time.Millisecond
	diskPath := t.TempDir()
	item := filepath.Join("pvc-a-r1", "01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-head-000.img")
	path := writeEraseItem(t, diskPath, item, 4096)
	skipWithoutWriteLease(t, path)

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	status := scanOnce(t, srv, events, diskPath)
	if status.ItemCount != 1 || status.BlockedItemCount != 1 || len(status.ReadyItems) != 0 {
		t.Fatalf("summary with an open file = %v, want one blocked item", status)
	}

	// Without a change, the next scans send no event.
	expectNoEraseEvent(t, events, 200*time.Millisecond)

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	waitEraseEvent(t, events)
	status = eraseStatus(t, srv, diskPath)[testDiskUUID]
	if status.BlockedItemCount != 0 || !reflect.DeepEqual(status.ReadyItems, []string{item}) {
		t.Fatalf("summary after the close = %v, want one ready item", status)
	}
}

func TestDiskEraseStatusLinkRule(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()

	// An item with a name left in its replica directory is blocked.
	blocked := filepath.Join("pvc-a-r1", "01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s1.img")
	blockedPath := writeEraseItem(t, diskPath, blocked, 4096)
	replicaName := filepath.Join(diskPath, "replicas", "pvc-a-r1", "volume-snap-s1.img")
	if err := os.MkdirAll(filepath.Dir(replicaName), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(blockedPath, replicaName); err != nil {
		t.Fatal(err)
	}

	// Two items of one inode: one ready item, and the size counts once.
	first := filepath.Join("pvc-b-r2", "01a253ab-1c01-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s2.img")
	second := filepath.Join("pvc-b-r2", "01a253ab-1c02-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s3.img")
	firstPath := writeEraseItem(t, diskPath, first, 8192)
	if err := os.Link(firstPath, filepath.Join(diskPath, eraseFolderName, second)); err != nil {
		t.Fatal(err)
	}

	var wantSize int64
	for _, p := range []string{blockedPath, firstPath} {
		var st syscall.Stat_t
		if err := syscall.Stat(p, &st); err != nil {
			t.Fatal(err)
		}
		wantSize += st.Blocks * 512
	}

	status := scanOnce(t, srv, events, diskPath)
	if status.ItemCount != 3 || status.BlockedItemCount != 1 || status.ItemSize != wantSize {
		t.Errorf("itemCount = %v, blockedItemCount = %v, itemSize = %v, want 3, 1, %v", status.ItemCount, status.BlockedItemCount, status.ItemSize, wantSize)
	}
	if !reflect.DeepEqual(status.ReadyItems, []string{first}) {
		t.Errorf("readyItems = %v, want %v", status.ReadyItems, []string{first})
	}
}

func TestDiskEraseStatusRemovesEmptyFolderOfGoneReplica(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	gone := filepath.Join(diskPath, eraseFolderName, "pvc-a-r1")
	kept := filepath.Join(diskPath, eraseFolderName, "pvc-b-r2")
	for _, dir := range []string{gone, kept, filepath.Join(diskPath, "replicas", "pvc-b-r2")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}

	scanOnce(t, srv, events, diskPath)
	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Errorf("empty folder of a gone replica directory: %v, want removed", err)
	}
	if _, err := os.Stat(kept); err != nil {
		t.Errorf("empty folder of an existing replica directory: %v, want kept", err)
	}
}

// skipWithoutWriteLease skips the test when the filesystem of path refuses a
// write lease, for example when leases are disabled.
func skipWithoutWriteLease(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETLEASE, syscall.F_WRLCK); errno != 0 {
		t.Skipf("write lease not available: %v", errno)
	}
}

// holdWriteLease opens the file and takes a write lease until the end of
// the test.
func holdWriteLease(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETLEASE, syscall.F_WRLCK); errno != 0 {
		t.Skipf("write lease not available: %v", errno)
	}
}

// skipWithoutFiemap skips the test when the filesystem of path has no
// FIEMAP, which EraseFile needs, for example tmpfs.
func skipWithoutFiemap(t *testing.T, path string) {
	t.Helper()
	fileIo, err := sparse.NewDirectFileIoProcessor(path, os.O_RDONLY, 0)
	if err != nil {
		t.Skipf("direct I/O not available: %v", err)
	}
	defer func() { _ = fileIo.Close() }()
	if _, err := sparse.GetFiemapExtents(fileIo); err != nil {
		t.Skipf("FIEMAP not available: %v", err)
	}
}

type eraseLogHook struct {
	lock    sync.Mutex
	entries []*logrus.Entry
}

func (h *eraseLogHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h *eraseLogHook) Fire(e *logrus.Entry) error {
	h.lock.Lock()
	defer h.lock.Unlock()
	h.entries = append(h.entries, e)
	return nil
}

// find returns the first log entry whose message contains s, or nil.
func (h *eraseLogHook) find(s string) *logrus.Entry {
	h.lock.Lock()
	defer h.lock.Unlock()
	for _, e := range h.entries {
		if strings.Contains(e.Message, s) {
			return e
		}
	}
	return nil
}

func (h *eraseLogHook) contains(s string) bool {
	return h.find(s) != nil
}

func addEraseLogHook(t *testing.T) *eraseLogHook {
	t.Helper()
	hook := &eraseLogHook{}
	oldHooks := logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{})
	logrus.AddHook(hook)
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(oldHooks) })
	return hook
}

func TestDiskEraseStatusOpenErrorIsBlocked(t *testing.T) {
	hook := addEraseLogHook(t)
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	item := filepath.Join("pvc-a-r1", "01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-head-000.img")
	path := writeEraseItem(t, diskPath, item, 4096)

	// A write lease of another descriptor makes the non-blocking open of the
	// scanner fail with EWOULDBLOCK.
	holdWriteLease(t, path)

	status := scanOnce(t, srv, events, diskPath)
	if status.ItemCount != 1 || status.BlockedItemCount != 1 || len(status.ReadyItems) != 0 {
		t.Errorf("summary = %v, want one blocked item", status)
	}
	if !hook.contains("failed to open the erase item") {
		t.Error("no log line for the failed open")
	}
}

func TestDiskEraseStatusDropsDiskOfLastRequest(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	scanOnce(t, srv, events, diskPath)

	if _, err := srv.DiskEraseStatus(context.Background(), &rpc.DiskEraseStatusRequest{}); err != nil {
		t.Fatal(err)
	}
	// A disk that the last request did not name has no summary until its
	// next scan ends.
	scanOnce(t, srv, events, diskPath)
}

func TestDiskEraseStatusStopsWithoutCall(t *testing.T) {
	srv, events := newEraseTestServer(t)
	srv.eraseScanner.scanInterval = 20 * time.Millisecond
	srv.eraseScanner.idleTimeout = 100 * time.Millisecond
	diskPath := t.TempDir()
	scanOnce(t, srv, events, diskPath)

	// Wait for the stop, then add an item: a stopped scanner does not see it.
	time.Sleep(300 * time.Millisecond)
	writeEraseItem(t, diskPath, filepath.Join("pvc-a-r1", "01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-head-000.img"), 4096)
	expectNoEraseEvent(t, events, 200*time.Millisecond)

	// The stop dropped the state, so the next call starts a new first scan.
	status := scanOnce(t, srv, events, diskPath)
	if status.ItemCount != 1 {
		t.Errorf("itemCount = %v, want 1", status.ItemCount)
	}
}

const (
	testEraseItem  = "pvc-a-r1/01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s1.img"
	testEraseItem2 = "pvc-a-r1/01a253ab-1c01-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s2.img"
)

var errInjectedWrite = errors.New("injected write error")

func eraseItemStart(t *testing.T, srv *Server, diskPath, item string) rpc.DiskEraseItemStartResult {
	t.Helper()
	resp, err := srv.DiskEraseItemStart(context.Background(), &rpc.DiskEraseItemStartRequest{
		DiskUuid: testDiskUUID, DiskPath: diskPath, Item: item,
	})
	if err != nil {
		t.Fatalf("DiskEraseItemStart failed: %v", err)
	}
	return resp.Result
}

// waitEraseSummary waits for events until the summary of the disk matches.
func waitEraseSummary(t *testing.T, srv *Server, events chan struct{}, diskPath string, match func(*rpc.DiskEraseDiskStatus) bool) *rpc.DiskEraseDiskStatus {
	t.Helper()
	deadline := time.After(testEventTimeout)
	for {
		if status, ok := eraseStatus(t, srv, diskPath)[testDiskUUID]; ok && match(status) {
			return status
		}
		select {
		case <-events:
		case <-deadline:
			t.Fatalf("summary = %v, did not change as expected", eraseStatus(t, srv, diskPath)[testDiskUUID])
		}
	}
}

// waitEraserIdle waits for the end of the current overwrite, which sends no
// event after a stop.
func waitEraserIdle(t *testing.T, srv *Server, diskPath string) {
	t.Helper()
	deadline := time.Now().Add(testEventTimeout)
	for {
		if status, ok := eraseStatus(t, srv, diskPath)[testDiskUUID]; ok && status.CurrentFile == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the overwrite did not end")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// fakeErase replaces the overwrite. For each byte count that step sends, it
// calls progress. When the test closes written, it returns err.
type fakeErase struct {
	written  chan int64
	progress chan bool
	done     chan struct{}
}

func newFakeErase(srv *Server, total int64, err error) *fakeErase {
	f := &fakeErase{written: make(chan int64), progress: make(chan bool), done: make(chan struct{})}
	srv.eraser.writeLease = func(*os.File) error { return nil }
	srv.eraser.eraseFile = func(ctx context.Context, _ *os.File, progress func(written, total int64) bool) (int64, bool, error) {
		defer close(f.done)
		var written int64
		for {
			select {
			case <-ctx.Done():
				return written, false, ctx.Err()
			case w, ok := <-f.written:
				if !ok {
					return written, err == nil && written == total, err
				}
				written = w
				more := progress(w, total)
				f.progress <- more
				if !more {
					return written, false, nil
				}
			}
		}
	}
	return f
}

func (f *fakeErase) step(t *testing.T, written int64) bool {
	t.Helper()
	select {
	case f.written <- written:
	case <-time.After(testEventTimeout):
		t.Fatal("the overwrite did not call EraseFile")
	}
	return <-f.progress
}

func (f *fakeErase) finish(t *testing.T) {
	t.Helper()
	close(f.written)
	<-f.done
}

func TestDiskEraseItemStartOverwritesAndRemovesAllNames(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	firstPath := writeEraseItem(t, diskPath, testEraseItem, 0)
	if err := os.WriteFile(firstPath, bytes.Repeat([]byte{0xa5}, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	secondPath := filepath.Join(diskPath, eraseFolderName, testEraseItem2)
	if err := os.Link(firstPath, secondPath); err != nil {
		t.Fatal(err)
	}
	skipWithoutWriteLease(t, firstPath)
	skipWithoutFiemap(t, firstPath)
	scanOnce(t, srv, events, diskPath)

	type eraseResult struct {
		data    []byte
		summary *rpc.DiskEraseDiskStatus
	}
	results := make(chan eraseResult, 2)
	srv.eraser.eraseFile = func(ctx context.Context, file *os.File, progress func(written, total int64) bool) (int64, bool, error) {
		n, completed, err := sparse.EraseFile(ctx, file, progress)
		result := eraseResult{data: make([]byte, 8192)}
		if _, err := file.ReadAt(result.data, 0); err != nil {
			result.data = nil
		}
		if resp, err := srv.DiskEraseStatus(ctx, &rpc.DiskEraseStatusRequest{Disks: []*rpc.DiskEraseDisk{{DiskUuid: testDiskUUID, DiskPath: diskPath}}}); err == nil {
			result.summary = resp.Disks[testDiskUUID]
		}
		results <- result
		return n, completed, err
	}

	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	// The end report of a successful removal makes the scanner scan again.
	waitEraseSummary(t, srv, events, diskPath, func(s *rpc.DiskEraseDiskStatus) bool {
		return s.ItemCount == 0 && s.CurrentFile == ""
	})

	result := <-results
	if len(results) != 0 {
		t.Error("the inode was overwritten more than once")
	}
	if !bytes.Equal(result.data, make([]byte, 8192)) {
		t.Error("the file has data that is not zero after the overwrite")
	}
	want := &rpc.DiskEraseDiskStatus{
		ItemCount: 2, ItemSize: 8192, BlockedItemCount: 0, ReadyItems: []string{testEraseItem},
		CurrentFile: testEraseItem, CurrentFileSize: 8192, CurrentFileBlockCount: 2, CurrentFileErasedBlockCount: 2,
	}
	if !proto.Equal(result.summary, want) {
		t.Errorf("summary at the end of the overwrite = %v, want %v", result.summary, want)
	}
	for _, p := range []string{firstPath, secondPath} {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Errorf("name %v after the overwrite: %v, want removed", p, err)
		}
	}
}

func TestDiskEraseItemStartNotStarted(t *testing.T) {
	notFound := rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_FOUND
	notReady := rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_READY
	for _, tc := range []struct {
		name     string
		diskUUID string
		diskPath string // "" is the scanned disk
		item     string
		// change runs after the scan.
		change     func(t *testing.T, diskPath, path string)
		wantCode   grpccodes.Code
		wantResult rpc.DiskEraseItemStartResult
		wantLog    string
	}{
		{name: "empty UUID", item: testEraseItem, wantCode: grpccodes.InvalidArgument},
		{name: "relative disk path", diskUUID: testDiskUUID, diskPath: "var/lib/longhorn", item: testEraseItem, wantCode: grpccodes.InvalidArgument},
		{name: "item outside the erase folder", diskUUID: testDiskUUID, item: "../replicas/pvc-a-r1/volume-head-000.img", wantCode: grpccodes.InvalidArgument},
		{name: "unknown disk UUID", diskUUID: "disk-uuid-2", item: testEraseItem, wantResult: notFound},
		{name: "unknown disk path", diskUUID: testDiskUUID, diskPath: "/var/lib/longhorn", item: testEraseItem, wantResult: notFound},
		{name: "missing item", diskUUID: testDiskUUID, item: "pvc-a-r1/01a253ab-1c02-7a2b-9c3d-4e5f6a7b8c9d-volume-snap-s3.img", wantResult: notFound},
		{
			name: "recorded name gone after the scan", diskUUID: testDiskUUID, item: testEraseItem, wantResult: notReady,
			change: func(t *testing.T, diskPath, path string) {
				if err := os.Remove(filepath.Join(diskPath, eraseFolderName, testEraseItem2)); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "name in a replica directory after the scan", diskUUID: testDiskUUID, item: testEraseItem, wantResult: notReady,
			change: func(t *testing.T, diskPath, path string) {
				replicaName := filepath.Join(diskPath, "replicas", "pvc-a-r1", "volume-snap-s1.img")
				if err := os.MkdirAll(filepath.Dir(replicaName), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.Link(path, replicaName); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "reader opened the file after the scan", diskUUID: testDiskUUID, item: testEraseItem, wantResult: notReady,
			change: func(t *testing.T, diskPath, path string) {
				skipWithoutWriteLease(t, path)
				f, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = f.Close() })
			},
		},
		{
			name: "open error", diskUUID: testDiskUUID, item: testEraseItem, wantResult: notReady, wantLog: "failed to open the erase item",
			// A write lease of another descriptor makes the non-blocking open
			// fail with EWOULDBLOCK.
			change: func(t *testing.T, diskPath, path string) { holdWriteLease(t, path) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hook := addEraseLogHook(t)
			srv, events := newEraseTestServer(t)
			diskPath := t.TempDir()
			path := writeEraseItem(t, diskPath, testEraseItem, 4096)
			if err := os.Link(path, filepath.Join(diskPath, eraseFolderName, testEraseItem2)); err != nil {
				t.Fatal(err)
			}
			scanOnce(t, srv, events, diskPath)
			if tc.change != nil {
				tc.change(t, diskPath, path)
			}
			req := &rpc.DiskEraseItemStartRequest{DiskUuid: tc.diskUUID, DiskPath: cmp.Or(tc.diskPath, diskPath), Item: tc.item}

			// The second call shows that the answer cleared the busy mark.
			for range 2 {
				resp, err := srv.DiskEraseItemStart(context.Background(), req)
				if grpcstatus.Code(err) != tc.wantCode {
					t.Fatalf("error code = %v, want %v", grpcstatus.Code(err), tc.wantCode)
				}
				if err == nil && resp.Result != tc.wantResult {
					t.Errorf("result = %v, want %v", resp.Result, tc.wantResult)
				}
			}
			if tc.wantLog != "" && !hook.contains(tc.wantLog) {
				t.Errorf("no log line %q", tc.wantLog)
			}
		})
	}
}

func TestDiskEraseItemStartConcurrentCalls(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	writeEraseItem(t, diskPath, testEraseItem, 4096)
	scanOnce(t, srv, events, diskPath)
	fake := newFakeErase(srv, 4096, nil)

	results := make(chan rpc.DiskEraseItemStartResult, 2)
	for range 2 {
		go func() {
			resp, err := srv.DiskEraseItemStart(context.Background(), &rpc.DiskEraseItemStartRequest{DiskUuid: testDiskUUID, DiskPath: diskPath, Item: testEraseItem})
			if err != nil {
				results <- -1
				return
			}
			results <- resp.Result
		}()
	}
	got := map[rpc.DiskEraseItemStartResult]int{}
	for range 2 {
		got[<-results]++
	}
	if got[rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED] != 1 || got[rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_BUSY] != 1 {
		t.Fatalf("results = %v, want one started and one busy", got)
	}
	// A call during the overwrite answers busy.
	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_BUSY {
		t.Errorf("result during the overwrite = %v, want busy", result)
	}

	fake.step(t, 4096)
	fake.finish(t)
	waitEraseSummary(t, srv, events, diskPath, func(s *rpc.DiskEraseDiskStatus) bool { return s.ItemCount == 0 && s.CurrentFile == "" })
	// The end clears the busy mark.
	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_FOUND {
		t.Errorf("result after the end = %v, want notFound", result)
	}
}

func TestDiskEraseItemStartCurrentFile(t *testing.T) {
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	writeEraseItem(t, diskPath, testEraseItem, 16384)
	scanOnce(t, srv, events, diskPath)
	fake := newFakeErase(srv, 8192, nil)

	// A new item after the scan shows only after a scan.
	writeEraseItem(t, diskPath, testEraseItem2, 4096)
	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	// The start notification comes before the answer.
	select {
	case <-events:
	default:
		t.Fatal("no event for the start of the overwrite")
	}

	current := func() []int64 {
		s := eraseStatus(t, srv, diskPath)[testDiskUUID]
		if s.CurrentFile != testEraseItem {
			t.Errorf("currentFile = %q, want %q", s.CurrentFile, testEraseItem)
		}
		// The start notification starts no scan.
		if s.ItemCount != 1 {
			t.Errorf("itemCount = %v, want 1", s.ItemCount)
		}
		return []int64{s.CurrentFileSize, s.CurrentFileBlockCount, s.CurrentFileErasedBlockCount}
	}
	for _, step := range []struct {
		written int64
		want    []int64
	}{
		{written: -1, want: []int64{16384, 0, 0}},
		{written: 0, want: []int64{16384, 2, 0}},
		{written: 4096, want: []int64{16384, 2, 1}},
		{written: 8192, want: []int64{16384, 2, 2}},
	} {
		if step.written >= 0 && !fake.step(t, step.written) {
			t.Fatal("progress stopped the overwrite")
		}
		if got := current(); !reflect.DeepEqual(got, step.want) {
			t.Errorf("after %v bytes: size, blocks, erased blocks = %v, want %v", step.written, got, step.want)
		}
	}

	fake.finish(t)
	status := waitEraseSummary(t, srv, events, diskPath, func(s *rpc.DiskEraseDiskStatus) bool { return s.ItemCount == 1 && s.CurrentFile == "" })
	if status.CurrentFileSize != 0 || status.CurrentFileBlockCount != 0 || status.CurrentFileErasedBlockCount != 0 {
		t.Errorf("summary after the end = %v, want no current file", status)
	}
}

func TestDiskEraseItemStartUnerasedRelease(t *testing.T) {
	for _, tc := range []struct {
		name       string
		leaseErr   error
		eraseErr   error
		eraseCalls int
		wantReason error
	}{
		{name: "lease refused with EINVAL", leaseErr: syscall.EINVAL, eraseCalls: 0, wantReason: syscall.EINVAL},
		{name: "failed overwrite", eraseErr: errInjectedWrite, eraseCalls: 1, wantReason: errInjectedWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hook := addEraseLogHook(t)
			srv, events := newEraseTestServer(t)
			diskPath := t.TempDir()
			path := writeEraseItem(t, diskPath, testEraseItem, 4096)
			scanOnce(t, srv, events, diskPath)

			calls := make(chan struct{}, 2)
			srv.eraser.writeLease = func(*os.File) error { return tc.leaseErr }
			srv.eraser.eraseFile = func(context.Context, *os.File, func(int64, int64) bool) (int64, bool, error) {
				calls <- struct{}{}
				return 0, false, tc.eraseErr
			}
			if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
				t.Fatalf("result = %v, want started", result)
			}
			// An event comes after started (a smoke check: the end report also
			// sends one, so this does not tell the start event apart).
			select {
			case <-events:
			default:
				t.Fatal("no event for the start of the overwrite")
			}
			// The failure end removes the file, and the scanner scans again.
			waitEraseSummary(t, srv, events, diskPath, func(s *rpc.DiskEraseDiskStatus) bool { return s.ItemCount == 0 && s.CurrentFile == "" })
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Errorf("item after the failure end: %v, want removed", err)
			}
			if len(calls) != tc.eraseCalls {
				t.Errorf("EraseFile calls = %v, want %v", len(calls), tc.eraseCalls)
			}

			entry := hook.find("Unerased release")
			if entry == nil {
				t.Fatal("no unerased release log line")
			}
			wantFields := logrus.Fields{"operation": "secure erase", "replicaDirectory": "pvc-a-r1", "file": filepath.Base(testEraseItem)}
			for k, v := range wantFields {
				if entry.Data[k] != v {
					t.Errorf("log field %v = %v, want %v", k, entry.Data[k], v)
				}
			}
			if reason, _ := entry.Data[logrus.ErrorKey].(error); !errors.Is(reason, tc.wantReason) {
				t.Errorf("log reason = %v, want %v", entry.Data[logrus.ErrorKey], tc.wantReason)
			}
		})
	}
}

func TestDiskEraseItemStartFailedRemoval(t *testing.T) {
	hook := addEraseLogHook(t)
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	path := writeEraseItem(t, diskPath, testEraseItem, 4096)
	second := filepath.Join(diskPath, eraseFolderName, testEraseItem2)
	if err := os.Link(path, second); err != nil {
		t.Fatal(err)
	}
	status := scanOnce(t, srv, events, diskPath)
	if !reflect.DeepEqual(status.ReadyItems, []string{testEraseItem}) {
		t.Fatalf("readyItems = %v, want %v", status.ReadyItems, []string{testEraseItem})
	}

	// The second recorded name becomes a directory that is not empty, so its
	// removal fails also for root. A name outside the erase folder keeps the
	// link count of the scan.
	if err := os.Rename(second, filepath.Join(diskPath, "outside.img")); err != nil {
		t.Fatal(err)
	}
	writeEraseItem(t, diskPath, filepath.Join(testEraseItem2, "file"), 0)

	fake := newFakeErase(srv, 4096, nil)
	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	fake.step(t, 4096)
	fake.finish(t)

	// The names of the inode leave the ready list until the next scan.
	status = waitEraseSummary(t, srv, events, diskPath, func(s *rpc.DiskEraseDiskStatus) bool { return s.CurrentFile == "" && len(s.ReadyItems) == 0 })
	if status.ItemCount != 2 {
		t.Errorf("itemCount = %v, want 2 of the last scan", status.ItemCount)
	}
	if !hook.contains("failed to remove the erase item") {
		t.Error("no log line for the failed removal")
	}
	if hook.contains("Unerased release") {
		t.Error("unerased release logged after a completed overwrite")
	}
}

func TestDiskEraseItemStartStopsWhenUnlinked(t *testing.T) {
	hook := addEraseLogHook(t)
	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	writeEraseItem(t, diskPath, testEraseItem, 8192)
	scanOnce(t, srv, events, diskPath)
	fake := newFakeErase(srv, 8192, nil)

	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	waitEraseEvent(t, events)
	if !fake.step(t, 0) {
		t.Fatal("progress stopped the overwrite before the cancellation")
	}
	// An erase cancellation removes the erase folder.
	if err := os.RemoveAll(filepath.Join(diskPath, eraseFolderName)); err != nil {
		t.Fatal(err)
	}
	if fake.step(t, 4096) {
		t.Fatal("progress did not stop the overwrite of a file without a name")
	}
	<-fake.done

	waitEraserIdle(t, srv, diskPath)
	expectNoEraseEvent(t, events, 200*time.Millisecond)
	if hook.contains("Unerased release") || hook.contains("failed to remove") {
		t.Error("log line after a stop")
	}
}

func TestDiskEraseItemStartCanceledContext(t *testing.T) {
	hook := addEraseLogHook(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	events := make(chan struct{}, 1)
	srv, err := NewServer(ctx, false, "", nil, false, events)
	if err != nil {
		t.Fatal(err)
	}
	diskPath := t.TempDir()
	path := writeEraseItem(t, diskPath, testEraseItem, 4096)
	scanOnce(t, srv, events, diskPath)
	fake := newFakeErase(srv, 4096, nil)

	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	waitEraseEvent(t, events)
	cancel()
	<-fake.done

	waitEraserIdle(t, srv, diskPath)
	expectNoEraseEvent(t, events, 200*time.Millisecond)
	if _, err := os.Lstat(path); err != nil {
		t.Errorf("item after a canceled context: %v, want kept", err)
	}
	if hook.contains("Unerased release") {
		t.Error("unerased release logged after a canceled context")
	}
}

func TestDiskEraseItemStartContinuesAfterScannerStop(t *testing.T) {
	srv, events := newEraseTestServer(t)
	srv.eraseScanner.scanInterval = 20 * time.Millisecond
	srv.eraseScanner.idleTimeout = 100 * time.Millisecond
	diskPath := t.TempDir()
	path := writeEraseItem(t, diskPath, testEraseItem, 4096)
	scanOnce(t, srv, events, diskPath)
	fake := newFakeErase(srv, 4096, nil)

	if result := eraseItemStart(t, srv, diskPath, testEraseItem); result != rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED {
		t.Fatalf("result = %v, want started", result)
	}
	time.Sleep(300 * time.Millisecond)
	srv.eraseScanner.lock.Lock()
	running := srv.eraseScanner.running
	srv.eraseScanner.lock.Unlock()
	if running {
		t.Fatal("the scanner did not stop")
	}

	// The overwrite continues to its end and removes the item.
	fake.step(t, 4096)
	fake.finish(t)
	deadline := time.Now().Add(testEventTimeout)
	for _, err := os.Lstat(path); !os.IsNotExist(err); _, err = os.Lstat(path) {
		if time.Now().After(deadline) {
			t.Fatalf("item after the end: %v, want removed", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
