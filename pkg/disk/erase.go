package disk

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"

	"github.com/longhorn/sparse-tools/sparse"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"
)

const (
	eraseFolderName     = "erase"
	eraseReadyItemLimit = 10
)

// eraseScanner keeps the state of the erase folders of the disks that the
// last DiskEraseStatus request named. It only reports: the manager names
// each file to overwrite.
type eraseScanner struct {
	ctx context.Context
	// events gets a value, without a wait, when a scan, a start of the
	// eraser, or an end report changes the state.
	events chan<- struct{}
	// kick starts a scan of the disks that have no summary yet or that ask
	// for a rescan.
	kick chan struct{}

	scanInterval time.Duration
	idleTimeout  time.Duration

	lock     sync.Mutex
	running  bool
	lastCall time.Time
	disks    map[string]*eraseDisk // by disk UUID
}

type eraseDisk struct {
	path string
	// status is nil until a scan of the disk succeeds; a failed scan sets it
	// to nil. A scan or a report replaces it and does not change it, so a
	// caller can read it after the unlock.
	status *rpc.DiskEraseDiskStatus
	// names are the recorded names of each inode of the last scan, relative
	// to the erase folder.
	names map[eraseInode][]string
	// rescan asks for a scan at the next kick.
	rescan bool
}

type eraseInode struct {
	dev uint64
	ino uint64
}

// status sets the disks to scan, starts the scanner when it does not run,
// and returns the summary of each disk whose last scan succeeded.
func (s *eraseScanner) status(disks []*rpc.DiskEraseDisk) map[string]*rpc.DiskEraseDiskStatus {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.lastCall = time.Now()
	previous := s.disks
	s.disks = map[string]*eraseDisk{}
	added := false
	for _, d := range disks {
		if old, ok := previous[d.DiskUuid]; ok && old.path == d.DiskPath {
			s.disks[d.DiskUuid] = old
			continue
		}
		s.disks[d.DiskUuid] = &eraseDisk{path: d.DiskPath}
		added = true
	}

	if !s.running {
		s.running = true
		go s.run()
	}
	if added {
		s.kickScan()
	}

	result := map[string]*rpc.DiskEraseDiskStatus{}
	for uuid, d := range s.disks {
		if d.status != nil {
			result[uuid] = d.status
		}
	}
	return result
}

func (s *eraseScanner) run() {
	ticker := time.NewTicker(s.scanInterval)
	defer ticker.Stop()

	for {
		all := false
		select {
		case <-s.ctx.Done():
			return
		case <-s.kick:
		case <-ticker.C:
			all = true
		}

		s.lock.Lock()
		if time.Since(s.lastCall) >= s.idleTimeout {
			s.running = false
			s.disks = nil
			s.lock.Unlock()
			logrus.Infof("Disk Server: stopped the erase scanner after no DiskEraseStatus call for %v", s.idleTimeout)
			return
		}
		s.lock.Unlock()

		s.scan(all)
	}
}

// scan scans all disks, or only the disks without a summary and the disks
// that ask for a rescan.
func (s *eraseScanner) scan(all bool) {
	s.lock.Lock()
	disks := map[string]*eraseDisk{}
	for uuid, d := range s.disks {
		if all || d.status == nil || d.rescan {
			d.rescan = false
			disks[uuid] = d
		}
	}
	s.lock.Unlock()

	changed := false
	for uuid, d := range disks {
		status, names, err := scanEraseFolder(d.path)
		if err != nil {
			// A disk whose state is not known has no summary, so that it
			// does not show as clear.
			logrus.WithError(err).WithField("diskUUID", uuid).Warn("Disk Server: failed to scan the erase folder")
		}
		s.lock.Lock()
		// The last request can have dropped the disk during the scan.
		if s.disks[uuid] == d {
			d.names = names
			if !proto.Equal(d.status, status) {
				d.status = status
				changed = true
			}
		}
		s.lock.Unlock()
	}

	if changed {
		s.notify()
	}
}

// notify sends an event without a wait.
func (s *eraseScanner) notify() {
	select {
	case s.events <- struct{}{}:
	default:
	}
}

// kickScan starts a scan without a wait.
func (s *eraseScanner) kickScan() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// disk returns the state of the disk with this UUID and path, or nil when
// the scanner does not know it. The caller holds the lock.
func (s *eraseScanner) disk(diskUUID, diskPath string) *eraseDisk {
	if d, ok := s.disks[diskUUID]; ok && d.path == diskPath {
		return d
	}
	return nil
}

func (s *eraseScanner) knows(diskUUID, diskPath string) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.disk(diskUUID, diskPath) != nil
}

// inodeNames returns a copy of the recorded names of the inode on the disk.
func (s *eraseScanner) inodeNames(diskUUID, diskPath string, inode eraseInode) []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	if d := s.disk(diskUUID, diskPath); d != nil {
		return slices.Clone(d.names[inode])
	}
	return nil
}

// report takes the end report of an overwrite. After a failed removal, the
// names of the inode leave the ready list until the next scan. Otherwise
// the disk is scanned again.
func (s *eraseScanner) report(diskUUID, diskPath string, names []string, failedRemoval bool) {
	s.lock.Lock()
	if d := s.disk(diskUUID, diskPath); d != nil {
		if !failedRemoval {
			d.rescan = true
			s.kickScan()
		} else if d.status != nil {
			status := proto.Clone(d.status).(*rpc.DiskEraseDiskStatus)
			status.ReadyItems = slices.DeleteFunc(status.ReadyItems, func(item string) bool {
				return slices.Contains(names, item)
			})
			d.status = status
		}
	}
	s.lock.Unlock()
	// The end of the overwrite changes the current file of the summary.
	s.notify()
}

func scanEraseFolder(diskPath string) (*rpc.DiskEraseDiskStatus, map[eraseInode][]string, error) {
	eraseDir := filepath.Join(diskPath, eraseFolderName)
	dirs, err := os.ReadDir(eraseDir)
	if errors.Is(err, fs.ErrNotExist) {
		// Only a disk that exists has no erase folder: a wrong disk path
		// must not give a summary of zeros.
		if _, err := os.Stat(diskPath); err != nil {
			return nil, nil, errors.Wrapf(err, "failed to get the file info of disk %v", diskPath)
		}
		return &rpc.DiskEraseDiskStatus{}, nil, nil
	}
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to list %v", eraseDir)
	}

	type eraseName struct {
		item  string // path relative to the erase folder
		stat  *syscall.Stat_t
		inode eraseInode
	}
	var names []eraseName
	inodeNames := map[eraseInode][]string{}
	for _, dir := range dirs {
		if !dir.IsDir() {
			continue
		}
		dirPath := filepath.Join(eraseDir, dir.Name())
		files, err := os.ReadDir(dirPath)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, nil, errors.Wrapf(err, "failed to list %v", dirPath)
		}
		if len(files) == 0 {
			// An empty subdirectory stays while its replica directory exists,
			// for example for an orphaned replica.
			if _, err := os.Lstat(filepath.Join(diskPath, "replicas", dir.Name())); errors.Is(err, fs.ErrNotExist) {
				if err := os.Remove(dirPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
					logrus.WithError(err).Warnf("Disk Server: failed to remove the empty erase folder %v", dirPath)
				}
			}
			continue
		}
		for _, file := range files {
			if !file.Type().IsRegular() {
				continue
			}
			info, err := file.Info()
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, nil, errors.Wrapf(err, "failed to get the file info of %v", filepath.Join(dirPath, file.Name()))
			}
			stat := info.Sys().(*syscall.Stat_t)
			inode := eraseInode{dev: uint64(stat.Dev), ino: stat.Ino}
			item := filepath.Join(dir.Name(), file.Name())
			names = append(names, eraseName{item: item, stat: stat, inode: inode})
			inodeNames[inode] = append(inodeNames[inode], item)
		}
	}

	// An item name starts with a UUIDv7, so the oldest item comes first.
	sort.Slice(names, func(i, j int) bool {
		a, b := filepath.Base(names[i].item), filepath.Base(names[j].item)
		if a != b {
			return a < b
		}
		return names[i].item < names[j].item
	})

	status := &rpc.DiskEraseDiskStatus{}
	inodeReady := map[eraseInode]bool{}
	for _, name := range names {
		ready, checked := inodeReady[name.inode]
		if !checked {
			// Link rule: a name outside the erase folder, in a replica
			// directory, blocks the inode.
			if uint64(name.stat.Nlink) <= uint64(len(inodeNames[name.inode])) {
				var gone bool
				ready, gone = checkEraseItemWriteLease(filepath.Join(eraseDir, name.item))
				if gone {
					continue
				}
			}
			inodeReady[name.inode] = ready
			status.ItemSize += name.stat.Blocks * 512
			// Each inode is a ready item once, with its oldest name.
			if ready && len(status.ReadyItems) < eraseReadyItemLimit {
				status.ReadyItems = append(status.ReadyItems, name.item)
			}
		}
		status.ItemCount++
		if !ready {
			status.BlockedItemCount++
		}
	}
	return status, inodeNames, nil
}

// checkEraseItemWriteLease takes a write lease on the file and releases it.
// The kernel grants the lease only when no other descriptor of the inode is
// open, in any process. gone is true when the file does not exist.
func checkEraseItemWriteLease(path string) (ready, gone bool) {
	// O_NONBLOCK: do not wait for the break of a lease that another
	// instance manager holds.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return false, true
	}
	if err != nil {
		logrus.WithError(err).Warnf("Disk Server: failed to open the erase item %v", path)
		return false, false
	}
	// The close releases the lease.
	defer func() {
		if err := f.Close(); err != nil {
			logrus.WithError(err).Warnf("Disk Server: failed to close the erase item %v", path)
		}
	}()

	switch err := takeWriteLease(f); {
	case err == nil, errors.Is(err, syscall.EINVAL):
		// EINVAL: leases are disabled on the host or not supported by the
		// filesystem. The eraser handles this item.
		return true, false
	case errors.Is(err, syscall.EAGAIN):
		// Another descriptor of the inode is open.
		return false, false
	default:
		logrus.WithError(err).Warnf("Disk Server: failed to take a write lease on the erase item %v", path)
		return false, false
	}
}

// eraser overwrites the erase items that the manager names, one at a time
// for each disk, and removes them.
type eraser struct {
	// ctx stops an overwrite. It is the context of the server, not of a
	// request, so an overwrite continues after the scanner stops.
	ctx     context.Context
	scanner *eraseScanner
	// The overwrite and the lease check; tests replace them.
	eraseFile  func(ctx context.Context, file *os.File, progress func(written, total int64) bool) (int64, bool, error)
	writeLease func(file *os.File) error

	lock sync.Mutex
	// overwrites has an entry for each busy disk, by disk UUID.
	overwrites map[string]*eraseOverwrite
}

// eraseOverwrite is the current overwrite of a disk. item is "" until the
// overwrite starts.
type eraseOverwrite struct {
	item             string
	size             int64
	blockCount       int64
	erasedBlockCount int64
}

// start checks the item again and starts its overwrite in the background.
func (e *eraser) start(diskUUID, diskPath, item string) rpc.DiskEraseItemStartResult {
	if !e.scanner.knows(diskUUID, diskPath) {
		return rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_FOUND
	}
	e.lock.Lock()
	if _, busy := e.overwrites[diskUUID]; busy {
		e.lock.Unlock()
		return rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_BUSY
	}
	overwrite := &eraseOverwrite{}
	e.overwrites[diskUUID] = overwrite
	e.lock.Unlock()

	path := filepath.Join(diskPath, eraseFolderName, item)
	log := logrus.WithFields(logrus.Fields{"diskUUID": diskUUID, "item": item})
	notStarted := func(file *os.File, result rpc.DiskEraseItemStartResult) rpc.DiskEraseItemStartResult {
		if file != nil {
			closeEraseItem(file)
		}
		e.end(diskUUID)
		return result
	}

	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return notStarted(nil, rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_FOUND)
	}
	if err != nil {
		log.WithError(err).Warn("Disk Server: failed to open the erase item")
		return notStarted(nil, rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_READY)
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(int(file.Fd()), &stat); err != nil {
		log.WithError(err).Warn("Disk Server: failed to get the file info of the erase item")
		return notStarted(file, rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_READY)
	}

	// Link rule again: a smaller count tells that a recorded name went away
	// after the scan, and a larger one that the inode has another name.
	names := e.scanner.inodeNames(diskUUID, diskPath, eraseInode{dev: uint64(stat.Dev), ino: stat.Ino})
	if stat.Nlink == 0 || uint64(stat.Nlink) != uint64(len(names)) {
		return notStarted(file, rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_READY)
	}

	// Write lease again: a reader can have opened the file after the scan.
	// EINVAL tells that the host or the filesystem has no leases; then the
	// item goes to the failure end without an overwrite.
	leaseErr := e.writeLease(file)
	if leaseErr != nil && !errors.Is(leaseErr, syscall.EINVAL) {
		if !errors.Is(leaseErr, syscall.EAGAIN) {
			log.WithError(leaseErr).Warn("Disk Server: failed to take a write lease on the erase item")
		}
		return notStarted(file, rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_NOT_READY)
	}

	e.lock.Lock()
	overwrite.item = item
	overwrite.size = stat.Size
	e.lock.Unlock()
	e.scanner.notify()

	go e.erase(diskUUID, diskPath, file, names, overwrite, leaseErr)
	return rpc.DiskEraseItemStartResult_DISK_ERASE_ITEM_START_RESULT_STARTED
}

// erase overwrites the file with zeros unless leaseErr is set, then removes
// the names of the inode and reports the end to the scanner.
func (e *eraser) erase(diskUUID, diskPath string, file *os.File, names []string, overwrite *eraseOverwrite, leaseErr error) {
	var err error
	if leaseErr != nil {
		err = errors.Wrap(leaseErr, "the kernel refused the write lease")
	}
	unlinked := false
	if leaseErr == nil {
		var completed bool
		_, completed, err = e.eraseFile(e.ctx, file, func(written, total int64) bool {
			// An erase cancellation removes the erase folder; then the file
			// has no name. A failed fstat does not stop the overwrite.
			var stat syscall.Stat_t
			if syscall.Fstat(int(file.Fd()), &stat) == nil && stat.Nlink == 0 {
				unlinked = true
				return false
			}
			e.lock.Lock()
			overwrite.blockCount = (total + sparse.BlockSize - 1) / sparse.BlockSize
			overwrite.erasedBlockCount = written / sparse.BlockSize
			e.lock.Unlock()
			return true
		})
		// A stop can still return a sync error, so the stop decides first.
		if e.ctx.Err() != nil || unlinked {
			closeEraseItem(file)
			e.end(diskUUID)
			return
		}
		if err == nil && !completed {
			err = errors.New("the overwrite did not write all extents")
		}
	}

	eraseDir := filepath.Join(diskPath, eraseFolderName)
	failedRemoval := false
	for _, name := range names {
		log := logrus.WithFields(logrus.Fields{
			"operation":        "secure erase",
			"diskPath":         diskPath,
			"replicaDirectory": filepath.Dir(name),
			"file":             filepath.Base(name),
		})
		if removeErr := os.Remove(filepath.Join(eraseDir, name)); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
			log.WithError(removeErr).Warn("Disk Server: failed to remove the erase item")
			failedRemoval = true
		}
		if err != nil {
			log.WithError(err).Warn("Unerased release: removing the erase item without a complete overwrite")
		}
	}
	closeEraseItem(file)
	e.end(diskUUID)
	e.scanner.report(diskUUID, diskPath, names, failedRemoval)
}

// end clears the busy mark and the current overwrite of the disk.
func (e *eraser) end(diskUUID string) {
	e.lock.Lock()
	defer e.lock.Unlock()
	delete(e.overwrites, diskUUID)
}

// addCurrentFiles adds the current overwrite of each disk to its summary.
func (e *eraser) addCurrentFiles(summaries map[string]*rpc.DiskEraseDiskStatus) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for diskUUID, summary := range summaries {
		overwrite, ok := e.overwrites[diskUUID]
		if !ok || overwrite.item == "" {
			continue
		}
		// The scanner keeps the stored message; change a copy.
		summary = proto.Clone(summary).(*rpc.DiskEraseDiskStatus)
		summary.CurrentFile = overwrite.item
		summary.CurrentFileSize = overwrite.size
		summary.CurrentFileBlockCount = overwrite.blockCount
		summary.CurrentFileErasedBlockCount = overwrite.erasedBlockCount
		summaries[diskUUID] = summary
	}
}

// takeWriteLease takes a write lease on the file and releases it at once.
func takeWriteLease(file *os.File) error {
	for _, lease := range []int{syscall.F_WRLCK, syscall.F_UNLCK} {
		if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, file.Fd(), syscall.F_SETLEASE, uintptr(lease)); errno != 0 {
			return errno
		}
	}
	return nil
}

func closeEraseItem(file *os.File) {
	if err := file.Close(); err != nil {
		logrus.WithError(err).Warnf("Disk Server: failed to close the erase item %v", file.Name())
	}
}
