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

	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/internal/slogutil"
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

var errNoSuchProposal = errors.New("no such proposal (it was withdrawn or changed)")

// AcceptProposal makes the change that the given remote device proposed
// for the given item (see protocol.ProposalVersion) our own: the proposed
// content is downloaded from that device and put in place, the previous
// version is archived when versioning is enabled, and a scan announces the
// result to the cluster as a regular change of ours.
func (f *sendOnlyFolder) AcceptProposal(ctx context.Context, device protocol.DeviceID, name string) error {
	prop, err := f.getProposal(device, name)
	if err != nil {
		return err
	}
	name = prop.Name

	if f.ignores.Match(name).IsIgnored() {
		return fmt.Errorf("%s: item is ignored locally", name)
	}

	var tempName string
	switch {
	case prop.IsDeleted(), prop.IsDirectory():
		// Nothing to download
	case prop.Type == protocol.FileInfoTypeFile:
		// Download outside of the folder loop, this may take a while.
		tempName, err = f.downloadProposal(ctx, device, prop)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("%s: accepting proposals of this item type is not supported", name)
	}

	err = f.doInSync(func(ctx context.Context) error {
		// Make sure the proposal did not change while downloading.
		cur, err := f.getProposal(device, name)
		if err != nil {
			return err
		}
		if cur.Type != prop.Type || cur.Deleted != prop.Deleted || !cur.BlocksEqual(prop) {
			return errNoSuchProposal
		}
		if err := f.applyProposal(prop, tempName); err != nil {
			return err
		}
		f.sl.InfoContext(ctx, "Accepted proposed change", slogutil.FilePath(name), "device", device.Short())
		return f.scanSubdirs(ctx, []string{name})
	})
	if tempName != "" {
		_ = f.mtimefs.Remove(tempName) // no-op if it was renamed into place
	}
	return err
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
func (f *sendOnlyFolder) downloadProposal(ctx context.Context, device protocol.DeviceID, prop protocol.FileInfo) (string, error) {
	if dir := filepath.Dir(prop.Name); dir != "." {
		if err := f.mtimefs.MkdirAll(dir, 0o777); err != nil {
			return "", fmt.Errorf("creating parent directory: %w", err)
		}
	}
	tempName := fs.TempName(prop.Name)
	fd, err := f.mtimefs.Create(tempName)
	if err != nil {
		return "", fmt.Errorf("creating temporary file: %w", err)
	}
	ok := false
	defer func() {
		fd.Close()
		if !ok {
			_ = f.mtimefs.Remove(tempName)
		}
	}()

	var offset int64
	for i, block := range prop.Blocks {
		block.Offset = offset
		offset += int64(block.Size)
		if block.IsEmpty() {
			// All zeroes; the Truncate below takes care of it.
			continue
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		data, err := f.model.RequestGlobal(ctx, device, f.folderID, prop.Name, i, block.Offset, block.Size, block.Hash, false)
		if err != nil {
			return "", fmt.Errorf("requesting block %d from %s: %w", i, device.Short(), err)
		}
		if !scanner.Validate(data, block.Hash) {
			return "", fmt.Errorf("block %d from %s has the wrong hash (the file changed on the remote side?)", i, device.Short())
		}
		if _, err := fd.WriteAt(data, block.Offset); err != nil {
			return "", fmt.Errorf("writing temporary file: %w", err)
		}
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
// downloaded content for files.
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
		return f.archiveOrRemove(name)

	case prop.IsDirectory():
		if exists && !stat.IsDir() {
			if err := f.archiveOrRemove(name); err != nil {
				return err
			}
		}
		return f.mtimefs.MkdirAll(name, 0o777)

	default:
		if exists {
			if stat.IsDir() {
				return fmt.Errorf("%s: a directory is in the way", name)
			}
			if err := f.archiveOrRemove(name); err != nil {
				return err
			}
		}
		if !f.IgnorePerms && !prop.NoPermissions {
			if err := f.mtimefs.Chmod(tempName, fs.FileMode(prop.Permissions&0o777)); err != nil {
				return fmt.Errorf("setting permissions: %w", err)
			}
		}
		if err := f.mtimefs.Rename(tempName, name); err != nil {
			return fmt.Errorf("moving file into place: %w", err)
		}
		return f.mtimefs.Chtimes(name, prop.ModTime(), prop.ModTime())
	}
}

func (f *sendOnlyFolder) archiveOrRemove(name string) error {
	if f.proposalVersioner != nil {
		return f.proposalVersioner.Archive(name)
	}
	return f.mtimefs.Remove(name)
}
