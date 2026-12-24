// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

// A proposed item that disappears must be announced as gone, or the other
// devices list the proposal forever.
func TestProposedItemDeletedIsAnnounced(t *testing.T) {
	m, f, wcfgCancel := setupROFolder(t)
	defer wcfgCancel()
	defer cleanupModel(m)
	ffs := f.Filesystem()
	must(t, ffs.MkdirAll(".stfolder", 0o755))

	const proposed, unproposed = "proposed", "unproposed"
	writeFilePerm(t, ffs, proposed, []byte("hello\n"), 0o644)
	writeFilePerm(t, ffs, unproposed, []byte("world\n"), 0o644)
	must(t, m.ScanFolder("ro"))
	must(t, m.ProposeLocalChanges("ro", []string{proposed}, true))

	before, ok := m.testCurrentFolderFile("ro", proposed)
	if !ok || !before.IsProposed() {
		t.Fatalf("expected a proposed item, got %v (%v)", before, ok)
	}
	if !protocol.IsProposalVersion(prepareFileInfoForIndex(before).Version) {
		t.Fatal("expected the item to be announced as proposed")
	}

	must(t, ffs.Remove(proposed))
	must(t, ffs.Remove(unproposed))

	// The announcement must still be there to be sent after further scans,
	// as the other device might not be connected right now.
	for i := range 3 {
		must(t, m.ScanFolder("ro"))

		after, ok := m.testCurrentFolderFile("ro", proposed)
		if !ok {
			t.Fatalf("scan %d: the deleted item is not tracked, nobody is told about it", i)
		}
		if after.Sequence <= before.Sequence {
			t.Errorf("scan %d: sequence did not increase, the change is not sent", i)
		}
		ann := prepareFileInfoForIndex(after)
		if !ann.IsDeleted() || ann.IsInvalid() || !ann.Version.IsEmpty() {
			t.Errorf("scan %d: expected a deleted item older than anything else, got %v", i, ann)
		}
	}

	// Others are none of the other devices' business and are forgotten.
	if fi, ok := m.testCurrentFolderFile("ro", unproposed); ok {
		t.Errorf("unexpectedly still tracking %v", fi)
	}
	if size := mustV(m.ReceiveOnlySize("ro")); size.TotalItems() != 0 {
		t.Errorf("expected no local changes, got %+v", size)
	}
}

const testProposalFolder = "so"

// setupProposals returns a model with a send only folder, for which device1
// has proposed a new file for each of the given names.
func setupProposals(t *testing.T, names ...string) (*testModel, *fakeConnection, fs.Filesystem) {
	t.Helper()

	w, cancel := newConfigWrapper(defaultCfg)
	t.Cleanup(cancel)
	cfg := w.RawCopy()
	fcfg := newFolderConfig()
	fcfg.ID = testProposalFolder
	fcfg.Label = testProposalFolder
	fcfg.Type = config.FolderTypeSendOnly
	cfg.Folders = []config.FolderConfiguration{fcfg}
	replace(t, w, cfg)

	m := newModel(t, w, myID, nil)
	m.ServeBackground()
	t.Cleanup(func() { cleanupModel(m) })
	ffs := fcfg.Filesystem()
	must(t, ffs.MkdirAll(".stfolder", 0o755))
	must(t, m.ScanFolder(testProposalFolder))

	conn := addFakeConn(m, device1, testProposalFolder)
	conn.fileData = make(map[string][]byte)
	var files []protocol.FileInfo
	for i, name := range names {
		data := []byte("data of " + name)
		conn.fileData[osutil.NativeFilename(name)] = data
		files = append(files, proposedFile(t, name, data, int64(i+1)))
	}
	must(t, m.Index(conn, &protocol.Index{Folder: testProposalFolder, Files: files, LastSequence: int64(len(files))}))
	return m, conn, ffs
}

// proposedFile returns a file the way it is received from a device that
// proposes it.
func proposedFile(t *testing.T, name string, data []byte, seq int64) protocol.FileInfo {
	t.Helper()
	blocks, err := scanner.Blocks(t.Context(), bytes.NewReader(data), protocol.MinBlockSize, int64(len(data)), nil)
	must(t, err)
	return protocol.FileInfo{
		Name:         name,
		Type:         protocol.FileInfoTypeFile,
		Size:         int64(len(data)),
		ModifiedS:    time.Now().Unix(),
		Permissions:  0o644,
		RawBlockSize: protocol.MinBlockSize,
		Blocks:       blocks,
		Sequence:     seq,
		Version:      protocol.ProposalVersion(),
		LocalFlags:   protocol.FlagLocalRemoteInvalid,
	}
}

func checkProposals(t *testing.T, m *testModel, expected ...string) {
	t.Helper()
	props := mustV(m.RemoteProposals(testProposalFolder))
	var names []string
	for _, p := range props {
		names = append(names, p.Name)
	}
	if len(names) != len(expected) {
		t.Fatalf("expected proposals %q, got %q", expected, names)
	}
	for i := range names {
		if names[i] != expected[i] {
			t.Fatalf("expected proposals %q, got %q", expected, names)
		}
	}
}

// The deletion announced by a fixed proposing device (see
// TestProposedItemDeletedIsAnnounced) removes the proposal.
func TestProposalGoneWhenItemDeleted(t *testing.T) {
	m, conn, _ := setupProposals(t, "a", "b")
	checkProposals(t, m, "a", "b")

	must(t, m.IndexUpdate(conn, &protocol.IndexUpdate{Folder: testProposalFolder, PrevSequence: 2, LastSequence: 3, Files: []protocol.FileInfo{
		{Name: "a", Type: protocol.FileInfoTypeFile, Deleted: true, Sequence: 3},
	}}))
	checkProposals(t, m, "b")
	if size := mustV(m.NeedSize(testProposalFolder, protocol.LocalDeviceID)); size.TotalItems() != 0 {
		t.Errorf("expected to need nothing, got %+v", size)
	}
}

// Accepting something that the proposing device no longer has removes the
// proposal and leaves no traces on disk.
func TestAcceptProposalNoSuchFile(t *testing.T) {
	const gone = "dir/sub/gone"
	m, conn, ffs := setupProposals(t, "a", gone)
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		return nil, protocol.ErrNoSuchFile
	})

	checkProposals(t, m, "a", gone)

	err := m.AcceptRemoteProposal(t.Context(), testProposalFolder, device1, gone)
	if !errors.Is(err, ErrProposalGone) {
		t.Fatalf("expected %v, got %v", ErrProposalGone, err)
	}
	checkProposals(t, m, "a")
	if _, err := ffs.Lstat("dir"); !fs.IsNotExist(err) {
		t.Errorf("expected the created directories to be removed again, got %v", err)
	}
}

// Other errors might be temporary, the proposal stays.
func TestAcceptProposalTemporaryError(t *testing.T) {
	m, conn, _ := setupProposals(t, "a")
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		return nil, protocol.ErrGeneric
	})
	err := m.AcceptRemoteProposal(t.Context(), testProposalFolder, device1, "a")
	if err == nil || errors.Is(err, ErrProposalGone) {
		t.Fatalf("expected another error, got %v", err)
	}
	checkProposals(t, m, "a")
}

func TestAcceptProposal(t *testing.T) {
	m, conn, ffs := setupProposals(t, "dir/a", "b")
	must(t, m.AcceptRemoteProposal(t.Context(), testProposalFolder, device1, "dir/a"))
	checkProposals(t, m, "b")
	fd, err := ffs.Open("dir/a")
	must(t, err)
	defer fd.Close()
	buf := new(bytes.Buffer)
	_, err = buf.ReadFrom(fd)
	must(t, err)
	if !bytes.Equal(buf.Bytes(), conn.fileData[osutil.NativeFilename("dir/a")]) {
		t.Errorf("unexpected content %q", buf)
	}
}

func TestRejectProposal(t *testing.T) {
	m, conn, ffs := setupProposals(t, "a", "b", "c")

	must(t, m.RejectRemoteProposal(testProposalFolder, device1, "a"))
	checkProposals(t, m, "b", "c")
	if _, err := ffs.Lstat("a"); !fs.IsNotExist(err) {
		t.Errorf("rejecting must not touch the disk, got %v", err)
	}

	// It is gone, for both operations.
	if err := m.RejectRemoteProposal(testProposalFolder, device1, "a"); !errors.Is(err, errNoSuchProposal) {
		t.Errorf("expected %v, got %v", errNoSuchProposal, err)
	}
	if err := m.AcceptRemoteProposal(t.Context(), testProposalFolder, device1, "a"); !errors.Is(err, errNoSuchProposal) {
		t.Errorf("expected %v, got %v", errNoSuchProposal, err)
	}

	// The device's sequence must be unaffected, or it would send the
	// rejected proposal (and everything after it) again.
	if seq := mustV(m.sdb.GetDeviceSequence(testProposalFolder, device1)); seq != 3 {
		t.Errorf("expected the device sequence to remain 3, got %d", seq)
	}

	// Proposing again brings it back.
	must(t, m.IndexUpdate(conn, &protocol.IndexUpdate{Folder: testProposalFolder, PrevSequence: 3, LastSequence: 4, Files: []protocol.FileInfo{
		proposedFile(t, "a", []byte("new data"), 4),
	}}))
	checkProposals(t, m, "a", "b", "c")
}

func TestRejectProposalWrongFolderOrDevice(t *testing.T) {
	m, _, _ := setupProposals(t, "a")
	if err := m.RejectRemoteProposal("nonexistent", device1, "a"); !errors.Is(err, ErrFolderMissing) {
		t.Errorf("expected %v, got %v", ErrFolderMissing, err)
	}
	if err := m.RejectRemoteProposal(testProposalFolder, device2, "a"); err == nil {
		t.Error("expected an error for a device that does not share the folder")
	}
	checkProposals(t, m, "a")
}
