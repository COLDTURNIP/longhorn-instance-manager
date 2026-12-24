package disk

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"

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
	// events gets a value, without a wait, when a scan changes the state.
	events chan<- struct{}
	// kick starts a scan of the disks that have no summary yet.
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
	// to nil. A scan replaces it and does not change it, so a caller can read
	// it after the unlock.
	status *rpc.DiskEraseDiskStatus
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
		select {
		case s.kick <- struct{}{}:
		default:
		}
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

// scan scans all disks, or only the disks without a summary.
func (s *eraseScanner) scan(all bool) {
	s.lock.Lock()
	disks := map[string]*eraseDisk{}
	for uuid, d := range s.disks {
		if all || d.status == nil {
			disks[uuid] = d
		}
	}
	s.lock.Unlock()

	changed := false
	for uuid, d := range disks {
		status, err := scanEraseFolder(d.path)
		if err != nil {
			// A disk whose state is not known has no summary, so that it
			// does not show as clear.
			logrus.WithError(err).WithField("diskUUID", uuid).Warn("Disk Server: failed to scan the erase folder")
		}
		s.lock.Lock()
		// The last request can have dropped the disk during the scan.
		if s.disks[uuid] == d && !proto.Equal(d.status, status) {
			d.status = status
			changed = true
		}
		s.lock.Unlock()
	}

	if changed {
		select {
		case s.events <- struct{}{}:
		default:
		}
	}
}

func scanEraseFolder(diskPath string) (*rpc.DiskEraseDiskStatus, error) {
	eraseDir := filepath.Join(diskPath, eraseFolderName)
	dirs, err := os.ReadDir(eraseDir)
	if errors.Is(err, fs.ErrNotExist) {
		// Only a disk that exists has no erase folder: a wrong disk path
		// must not give a summary of zeros.
		if _, err := os.Stat(diskPath); err != nil {
			return nil, errors.Wrapf(err, "failed to get the file info of disk %v", diskPath)
		}
		return &rpc.DiskEraseDiskStatus{}, nil
	}
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list %v", eraseDir)
	}

	type eraseName struct {
		item  string // path relative to the erase folder
		stat  *syscall.Stat_t
		inode eraseInode
	}
	var names []eraseName
	nameCount := map[eraseInode]uint64{}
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
			return nil, errors.Wrapf(err, "failed to list %v", dirPath)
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
				return nil, errors.Wrapf(err, "failed to get the file info of %v", filepath.Join(dirPath, file.Name()))
			}
			stat := info.Sys().(*syscall.Stat_t)
			inode := eraseInode{dev: uint64(stat.Dev), ino: stat.Ino}
			names = append(names, eraseName{item: filepath.Join(dir.Name(), file.Name()), stat: stat, inode: inode})
			nameCount[inode]++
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
			if uint64(name.stat.Nlink) <= nameCount[name.inode] {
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
	return status, nil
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

	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETLEASE, syscall.F_WRLCK)
	switch errno {
	case 0, syscall.EINVAL:
		// EINVAL: leases are disabled on the host or not supported by the
		// filesystem. The eraser handles this item.
		return true, false
	case syscall.EAGAIN:
		// Another descriptor of the inode is open.
		return false, false
	default:
		logrus.WithError(errno).Warnf("Disk Server: failed to take a write lease on the erase item %v", path)
		return false, false
	}
}
