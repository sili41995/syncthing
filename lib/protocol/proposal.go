// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

// Proposed changes
//
// A receive only folder never propagates its local changes: they are sent
// to the other devices with the Invalid bit set and an empty version
// vector, so that nobody ever considers them newer than what they have.
//
// The user of a receive only folder can explicitly *propose* a local change
// to the other devices. A device that has the folder as send only can then
// *accept* the proposal (download the file from the proposing device and
// make it its own change) or leave it alone. Nothing changes on the send
// only side without its user's consent.
//
// To announce a proposal without changing the wire format, the otherwise
// empty version vector of the (still invalid) file is replaced by a vector
// holding a single counter with the ID ProposalMarkerID and the value zero.
// A counter with value zero is, by definition of version vectors,
// equivalent to a missing counter: every comparison treats the marker
// vector exactly like the empty vector. Devices that do not know about
// proposals therefore behave exactly as before.

// ProposalMarkerID is the counter ID ("PROPOSED" in ASCII) used to mark a
// receive only change as proposed.
const ProposalMarkerID ShortID = 0x50524f504f534544

// ProposalVersion returns the version vector announced for a proposed
// receive only change.
func ProposalVersion() Vector {
	return Vector{Counters: []Counter{{ID: ProposalMarkerID, Value: 0}}}
}

// IsProposalVersion returns true if the vector is the marker vector
// announced for a proposed receive only change.
func IsProposalVersion(v Vector) bool {
	return len(v.Counters) == 1 && v.Counters[0].ID == ProposalMarkerID && v.Counters[0].Value == 0
}

// IsRemoteProposal returns true if the file, as received from a remote
// device, is a receive only change that the remote user has proposed.
func (f FileInfo) IsRemoteProposal() bool {
	return f.LocalFlags&FlagLocalRemoteInvalid != 0 && IsProposalVersion(f.Version)
}
