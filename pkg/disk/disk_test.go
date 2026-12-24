package disk

import (
	"context"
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

type eraseLogHook struct {
	lock     sync.Mutex
	messages []string
}

func (h *eraseLogHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h *eraseLogHook) Fire(e *logrus.Entry) error {
	h.lock.Lock()
	defer h.lock.Unlock()
	h.messages = append(h.messages, e.Message)
	return nil
}

func (h *eraseLogHook) contains(s string) bool {
	h.lock.Lock()
	defer h.lock.Unlock()
	for _, m := range h.messages {
		if strings.Contains(m, s) {
			return true
		}
	}
	return false
}

func TestDiskEraseStatusOpenErrorIsBlocked(t *testing.T) {
	hook := &eraseLogHook{}
	oldHooks := logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{})
	logrus.AddHook(hook)
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(oldHooks) })

	srv, events := newEraseTestServer(t)
	diskPath := t.TempDir()
	item := filepath.Join("pvc-a-r1", "01a253ab-1c00-7a2b-9c3d-4e5f6a7b8c9d-volume-head-000.img")
	path := writeEraseItem(t, diskPath, item, 4096)

	// A write lease of another descriptor makes the non-blocking open of the
	// scanner fail with EWOULDBLOCK.
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETLEASE, syscall.F_WRLCK); errno != 0 {
		t.Skipf("write lease not available: %v", errno)
	}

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
