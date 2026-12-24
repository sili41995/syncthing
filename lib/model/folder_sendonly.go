// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/semaphore"
	"github.com/syncthing/syncthing/lib/versioner"
)

func init() {
	folderFactories[config.FolderTypeSendOnly] = newSendOnlyFolder
}

type sendOnlyFolder struct {
	*folder
	// Used only to archive the previous version of an item that is
	// replaced by accepting a remote proposal.
	proposalVersioner versioner.Versioner

	acceptMut sync.Mutex
	accepting map[string]*proposalJob // proposalKey -> job
}

func newSendOnlyFolder(model *model, ignores *ignore.Matcher, cfg config.FolderConfiguration, ver versioner.Versioner, evLogger events.Logger, ioLimiter *semaphore.Semaphore) service {
	f := &sendOnlyFolder{
		folder:            newFolder(model, ignores, cfg, evLogger, ioLimiter, nil),
		proposalVersioner: ver,
	}
	f.puller = f
	return f
}

func (*sendOnlyFolder) PullErrors() []FileError {
	return nil
}

// pull checks need for files that only differ by metadata (no changes on disk)
func (f *sendOnlyFolder) pull(ctx context.Context) (bool, error) {
	batch := NewFileInfoBatch(func(files []protocol.FileInfo) error {
		f.updateLocalsFromPulling(files)
		return nil
	})

	for file, err := range itererr.Zip(f.db.AllNeededGlobalFiles(f.folderID, protocol.LocalDeviceID, config.PullOrderAlphabetic, 0, 0)) {
		if err != nil {
			return false, err
		}
		if err := batch.FlushIfFull(); err != nil {
			return false, err
		}

		if f.ignores.Match(file.FileName()).IsIgnored() {
			file.SetIgnored()
			batch.Append(file)
			l.Debugln(f, "Handling ignored file", file)
			continue
		}

		curFile, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.FileName())
		if err != nil {
			return false, err
		}
		if !ok {
			if file.IsInvalid() || file.IsDeleted() {
				// Accept the file for accounting purposes
				batch.Append(file)
			}
			continue
		}

		if !file.IsEquivalentOptional(curFile, protocol.FileInfoComparison{
			ModTimeWindow:   f.modTimeWindow,
			IgnorePerms:     f.IgnorePerms,
			IgnoreOwnership: !f.SyncOwnership,
			IgnoreXattrs:    !f.SyncXattrs,
		}) {
			continue
		}

		batch.Append(file)
		l.Debugln(f, "Merging versions of identical file", file)
	}

	batch.Flush()

	return true, nil
}

func (f *sendOnlyFolder) Override() {
	f.doInSync(f.override)
}

func (f *sendOnlyFolder) override(ctx context.Context) error {
	f.sl.InfoContext(ctx, "Overriding global state ")

	f.setState(FolderScanning)

	batch := NewFileInfoBatch(func(files []protocol.FileInfo) error {
		f.updateLocalsFromScanning(files)
		return nil
	})

	for need, err := range itererr.Zip(f.db.AllNeededGlobalFiles(f.folderID, protocol.LocalDeviceID, config.PullOrderAlphabetic, 0, 0)) {
		if err != nil {
			return err
		}
		if err := batch.FlushIfFull(); err != nil {
			return err
		}

		have, haveOk, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, need.Name)
		if err != nil {
			return err
		}

		// Don't override files that are in a bad state (ignored,
		// unsupported, must rescan, ...).
		if haveOk && have.IsInvalid() {
			continue
		}

		if !haveOk || have.Name != need.Name {
			// We are missing the file
			need.SetDeleted(f.shortID)
		} else {
			// We have the file, replace with our version
			have.Version = have.Version.Merge(need.Version).Update(f.shortID)
			need = have
		}
		need.Sequence = 0
		batch.Append(need)
	}
	return batch.Flush()
}

// ErrProposalGone is returned when accepting a proposal that the proposing
// device can't provide any more, as the item was removed or changed there.
// The proposal is dismissed.
var ErrProposalGone = errors.New("the proposed version no longer exists on the proposing device, the proposal was removed")

var (
	errNoSuchProposal        = errors.New("no such proposal (it was withdrawn or changed)")
	errProposalBeingAccepted = errors.New("this proposal is already being accepted, please wait")
	proposalDownloadWorkers  = 8
	proposalRenameAttempts   = 10
	proposalRenameRetryPause = 500 * time.Millisecond
	proposalBackupPrefix     = proposalTempPrefix() + "orig~"
	proposalLockCheckPrefix  = proposalTempPrefix() + "check~"
)

// proposalTempPrefix returns the platform's prefix for temporary files,
// which the scanner ignores.
func proposalTempPrefix() string {
	if build.IsWindows {
		return fs.WindowsTempPrefix
	}
	return fs.UnixTempPrefix
}

// proposalJob tracks an accept in progress.
type proposalJob struct {
	total int64
	done  atomic.Int64
}

func proposalKey(device protocol.DeviceID, name string) string {
	return device.String() + "/" + name
}

// AcceptProgress returns how far an accept of the given proposal has come,
// or ok == false when it is not being accepted.
func (f *sendOnlyFolder) AcceptProgress(device protocol.DeviceID, name string) (done, total int64, ok bool) {
	f.acceptMut.Lock()
	defer f.acceptMut.Unlock()
	job, ok := f.accepting[proposalKey(device, name)]
	if !ok {
		return 0, 0, false
	}
	return job.done.Load(), job.total, true
}

// AcceptProposal makes the change that the given remote device proposed
// for the given item (see protocol.ProposalVersion) our own: the proposed
// content is downloaded from that device and put in place, the previous
// version is archived when versioning is enabled, and a scan announces the
// result to the cluster as a regular change of ours.
//
// If anything goes wrong the item on disk is left as it was.
func (f *sendOnlyFolder) AcceptProposal(ctx context.Context, device protocol.DeviceID, name string) error {
	prop, err := f.getProposal(device, name)
	if err != nil {
		return err
	}
	name = prop.Name

	if f.ignores.Match(name).IsIgnored() {
		return fmt.Errorf("%s: item is ignored locally", name)
	}
	if !prop.IsDeleted() && !prop.IsDirectory() && prop.Type != protocol.FileInfoTypeFile {
		return fmt.Errorf("%s: accepting proposals of this item type is not supported", name)
	}

	// Only one accept per item at a time; they would share the temporary
	// file.
	key := proposalKey(device, name)
	job := &proposalJob{total: prop.Size}
	f.acceptMut.Lock()
	if _, busy := f.accepting[key]; busy {
		f.acceptMut.Unlock()
		return errProposalBeingAccepted
	}
	if f.accepting == nil {
		f.accepting = make(map[string]*proposalJob)
	}
	f.accepting[key] = job
	f.acceptMut.Unlock()
	defer func() {
		f.acceptMut.Lock()
		delete(f.accepting, key)
		f.acceptMut.Unlock()
	}()

	var tempName string
	if !prop.IsDeleted() && prop.Type == protocol.FileInfoTypeFile {
		// Download outside of the folder loop, this may take a while.
		tempName, err = f.downloadProposal(ctx, device, prop, job)
		if errors.Is(err, protocol.ErrNoSuchFile) {
			// The item was removed or changed since. The device tells us
			// about that eventually, unless it runs an older version that
			// forgets about removed items silently. Either way this
			// proposal can never be accepted.
			if err := f.dismissProposal(ctx, device, prop); err != nil {
				return err
			}
			return ErrProposalGone
		}
		if err != nil {
			return err
		}
		defer f.mtimefs.Remove(tempName) // no-op if it was moved into place
	}

	var applyErr error
	err = f.doInSync(func(ctx context.Context) error {
		// Make sure the proposal did not change while downloading.
		cur, err := f.getProposal(device, name)
		if err != nil {
			applyErr = err
			return nil
		}
		if cur.Type != prop.Type || cur.Deleted != prop.Deleted || !cur.BlocksEqual(prop) {
			applyErr = errNoSuchProposal
			return nil
		}
		// Failing to apply is reported to the user, it is not an error
		// state of the folder.
		if err := f.applyProposal(prop, tempName); err != nil {
			applyErr = fmt.Errorf("%s: %w", name, err)
			f.sl.WarnContext(ctx, "Failed to accept proposed change", slogutil.FilePath(name), "device", device.Short(), slogutil.Error(err))
			return nil
		}
		f.sl.InfoContext(ctx, "Accepted proposed change", slogutil.FilePath(name), "device", device.Short())
		return f.scanSubdirs(ctx, []string{name})
	})
	if applyErr != nil {
		return applyErr
	}
	return err
}

// RejectProposal makes us forget about the given proposal. Nothing changes
// on disk or on the proposing device, whose user can propose the item again.
func (f *sendOnlyFolder) RejectProposal(ctx context.Context, device protocol.DeviceID, name string) error {
	prop, err := f.getProposal(device, name)
	if err != nil {
		return err
	}
	if _, _, busy := f.AcceptProgress(device, prop.Name); busy {
		return errProposalBeingAccepted
	}
	return f.dismissProposal(ctx, device, prop)
}

func (f *sendOnlyFolder) dismissProposal(ctx context.Context, device protocol.DeviceID, prop protocol.FileInfo) error {
	ok, err := f.db.DismissRemoteProposal(f.folderID, device, prop.Name, prop.Sequence)
	if err != nil {
		return err
	}
	if !ok {
		return errNoSuchProposal
	}
	f.sl.InfoContext(ctx, "Dismissed proposed change", slogutil.FilePath(prop.Name), "device", device.Short())
	return nil
}

func (f *sendOnlyFolder) getProposal(device protocol.DeviceID, name string) (protocol.FileInfo, error) {
	name, err := fs.Canonicalize(name)
	if err != nil {
		return protocol.FileInfo{}, err
	}
	fi, ok, err := f.db.GetDeviceFile(f.folderID, device, name)
	if err != nil {
		return protocol.FileInfo{}, err
	}
	if !ok || !fi.IsRemoteProposal() {
		return protocol.FileInfo{}, errNoSuchProposal
	}
	return fi, nil
}

// downloadProposal fetches the proposed file from the proposing device
// into a temporary file next to the final location and returns its name.
// Several blocks are requested at once, as latency (e.g. over a relay)
// otherwise dominates.
func (f *sendOnlyFolder) downloadProposal(ctx context.Context, device protocol.DeviceID, prop protocol.FileInfo, job *proposalJob) (string, error) {
	ok := false

	// Missing parent directories, innermost first. When failing they are
	// removed again (if still empty), or they would be sent to everyone.
	var newDirs []string
	for dir := filepath.Dir(prop.Name); dir != "."; dir = filepath.Dir(dir) {
		if _, err := f.mtimefs.Lstat(dir); !fs.IsNotExist(err) {
			break
		}
		newDirs = append(newDirs, dir)
	}
	if len(newDirs) > 0 {
		defer func() {
			if ok {
				return
			}
			for _, dir := range newDirs {
				if err := f.mtimefs.Remove(dir); err != nil {
					return
				}
			}
		}()
		if err := f.mtimefs.MkdirAll(newDirs[0], 0o777); err != nil {
			return "", fmt.Errorf("creating parent directory: %w", err)
		}
	}
	tempName := fs.TempName(prop.Name)
	fd, err := f.mtimefs.Create(tempName)
	if err != nil {
		return "", fmt.Errorf("creating temporary file: %w", err)
	}
	defer func() {
		fd.Close()
		if !ok {
			_ = f.mtimefs.Remove(tempName)
		}
	}()

	type blockJob struct {
		idx   int
		block protocol.BlockInfo
	}
	jobs := make(chan blockJob)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMut   sync.Mutex
		firstErr error
	)
	setErr := func(err error) {
		errMut.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMut.Unlock()
	}
	for range proposalDownloadWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bj := range jobs {
				data, err := f.model.RequestGlobal(ctx, device, f.folderID, prop.Name, bj.idx, bj.block.Offset, bj.block.Size, bj.block.Hash, false)
				if err != nil {
					setErr(fmt.Errorf("requesting block %d from %s: %w", bj.idx, device.Short(), err))
					continue
				}
				if !scanner.Validate(data, bj.block.Hash) {
					setErr(fmt.Errorf("block %d from %s has the wrong hash (the file changed on the remote side?)", bj.idx, device.Short()))
					continue
				}
				if _, err := fd.WriteAt(data, bj.block.Offset); err != nil {
					setErr(fmt.Errorf("writing temporary file: %w", err))
					continue
				}
				job.done.Add(int64(bj.block.Size))
			}
		}()
	}

	var offset int64
feed:
	for i, block := range prop.Blocks {
		block.Offset = offset
		offset += int64(block.Size)
		if block.IsEmpty() {
			// All zeroes; the Truncate below takes care of it.
			job.done.Add(int64(block.Size))
			continue
		}
		select {
		case jobs <- blockJob{idx: i, block: block}:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return "", firstErr
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := fd.Truncate(prop.Size); err != nil {
		return "", fmt.Errorf("writing temporary file: %w", err)
	}
	if !f.DisableFsync {
		if err := fd.Sync(); err != nil {
			return "", fmt.Errorf("syncing temporary file: %w", err)
		}
	}
	ok = true
	return tempName, nil
}

// applyProposal puts the proposed state on disk. tempName holds the
// downloaded content for files. On failure the item is left as it was.
func (f *sendOnlyFolder) applyProposal(prop protocol.FileInfo, tempName string) error {
	name := prop.Name
	stat, statErr := f.mtimefs.Lstat(name)
	exists := statErr == nil
	if statErr != nil && !fs.IsNotExist(statErr) {
		return statErr
	}

	switch {
	case prop.IsDeleted():
		if !exists {
			return nil
		}
		if stat.IsDir() {
			// Only empty directories are removed, their contents are
			// separate items.
			return f.mtimefs.Remove(name)
		}
		if err := f.checkNotInUse(name); err != nil {
			return err
		}
		return f.archiveOrRemove(name)

	case prop.IsDirectory():
		if exists && !stat.IsDir() {
			if err := f.checkNotInUse(name); err != nil {
				return err
			}
			if err := f.archiveOrRemove(name); err != nil {
				return err
			}
		}
		return f.mtimefs.MkdirAll(name, 0o777)

	default:
		if exists && stat.IsDir() {
			return errors.New("a directory is in the way")
		}
		if !f.IgnorePerms && !prop.NoPermissions {
			if err := f.mtimefs.Chmod(tempName, fs.FileMode(prop.Permissions&0o777)); err != nil {
				return fmt.Errorf("setting permissions: %w", err)
			}
		}
		if exists {
			if err := f.replaceFile(name, tempName); err != nil {
				return err
			}
		} else if err := f.renameWithRetry(tempName, name); err != nil {
			return fmt.Errorf("moving file into place: %w", err)
		}
		return f.mtimefs.Chtimes(name, prop.ModTime(), prop.ModTime())
	}
}

// replaceFile replaces the existing file name with tempName, archiving the
// old one when versioning is enabled. Either the replacement happens or
// the old file stays where it was.
func (f *sendOnlyFolder) replaceFile(name, tempName string) error {
	if f.proposalVersioner == nil {
		// Move the old file aside (fails if it is in use), move the new
		// one in, and put the old one back if that fails.
		backup := fs.TempNameWithPrefix(name, proposalBackupPrefix)
		if err := f.mtimefs.Rename(name, backup); err != nil {
			return errInUse(err)
		}
		if err := f.renameWithRetry(tempName, name); err != nil {
			if rerr := f.renameWithRetry(backup, name); rerr != nil {
				return fmt.Errorf("moving file into place: %w; the previous version could not be restored and is at %s: %v", err, backup, rerr)
			}
			return fmt.Errorf("moving file into place: %w", err)
		}
		_ = f.mtimefs.Remove(backup)
		return nil
	}

	if err := f.checkNotInUse(name); err != nil {
		return err
	}
	if err := f.proposalVersioner.Archive(name); err != nil {
		return fmt.Errorf("archiving previous version: %w", err)
	}
	if err := f.renameWithRetry(tempName, name); err != nil {
		if rerr := f.restoreLatestVersion(name); rerr != nil {
			return fmt.Errorf("moving file into place: %w; restoring the previous version failed, it is in the versions folder: %v", err, rerr)
		}
		return fmt.Errorf("moving file into place: %w", err)
	}
	return nil
}

// checkNotInUse fails if the file cannot be moved right now, typically
// because another program (e.g. a CAD application) has it open.
func (f *sendOnlyFolder) checkNotInUse(name string) error {
	probe := fs.TempNameWithPrefix(name, proposalLockCheckPrefix)
	if err := f.mtimefs.Rename(name, probe); err != nil {
		return errInUse(err)
	}
	if err := f.renameWithRetry(probe, name); err != nil {
		return fmt.Errorf("the file was temporarily renamed to %s and could not be renamed back: %w", probe, err)
	}
	return nil
}

func errInUse(err error) error {
	return fmt.Errorf("the current file cannot be replaced, is it open in another program? Close it and try again (%w)", err)
}

// renameWithRetry retries a failing rename for a few seconds, as virus
// scanners and indexers tend to hold freshly written files briefly.
func (f *sendOnlyFolder) renameWithRetry(from, to string) error {
	var err error
	for i := range proposalRenameAttempts {
		if i > 0 {
			time.Sleep(proposalRenameRetryPause)
		}
		if err = f.mtimefs.Rename(from, to); err == nil {
			return nil
		}
	}
	return err
}

// restoreLatestVersion puts back the most recently archived version of
// name.
func (f *sendOnlyFolder) restoreLatestVersion(name string) error {
	versions, err := f.proposalVersioner.GetVersions()
	if err != nil {
		return err
	}
	vs := versions[name]
	if len(vs) == 0 {
		vs = versions[filepath.ToSlash(name)]
	}
	if len(vs) == 0 {
		return errors.New("no archived version found")
	}
	latest := vs[0].VersionTime
	for _, v := range vs[1:] {
		if v.VersionTime.After(latest) {
			latest = v.VersionTime
		}
	}
	return f.proposalVersioner.Restore(name, latest)
}

func (f *sendOnlyFolder) archiveOrRemove(name string) error {
	if f.proposalVersioner != nil {
		return f.proposalVersioner.Archive(name)
	}
	return f.mtimefs.Remove(name)
}
