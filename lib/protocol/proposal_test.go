// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

import "testing"

func TestProposalVersionIsEquivalentToEmpty(t *testing.T) {
	t.Parallel()

	p := ProposalVersion()
	if !p.Equal(Vector{}) || !(Vector{}).Equal(p) {
		t.Fatal("proposal marker must compare equal to the empty vector")
	}

	other := Vector{}.Update(42)
	if p.Compare(other) != Lesser || other.Compare(p) != Greater {
		t.Fatal("proposal marker must be older than any real version")
	}

	// Survives the wire round trip
	if !IsProposalVersion(VectorFromWire(p.ToWire())) {
		t.Fatal("marker lost in wire round trip")
	}
	// and the database string round trip
	s := p.String()
	v, err := VectorFromString(s)
	if err != nil || !IsProposalVersion(v) {
		t.Fatal("marker lost in string round trip", err)
	}

	if IsProposalVersion(Vector{}) || IsProposalVersion(other) {
		t.Fatal("only the marker is a proposal version")
	}
}

func TestIsProposed(t *testing.T) {
	t.Parallel()

	f := FileInfo{LocalFlags: FlagLocalProposed}
	if f.IsProposed() {
		t.Error("proposed flag without receive only change is meaningless")
	}
	f.LocalFlags |= FlagLocalReceiveOnly
	if !f.IsProposed() {
		t.Error("should be proposed")
	}

	// As received from a remote
	r := FileInfoFromWire(f.ToWire(false))
	if r.IsRemoteProposal() {
		t.Error("not a proposal without the marker version")
	}
	f.Version = ProposalVersion()
	r = FileInfoFromWire(f.ToWire(false))
	if !r.IsRemoteProposal() {
		t.Error("should be a remote proposal")
	}
}
