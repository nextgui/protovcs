package server

import (
	"context"
	"errors"
	"fmt"

	protovcs "github.com/nextgui/protovcs"
)

// ErrBranchRefused is returned when the server's [RefPolicy] refuses a change
// to a branch. It is [protovcs.ErrBranchRefused], so a client over
// [Server.Transport] matches it the same way as one over the network.
var ErrBranchRefused = protovcs.ErrBranchRefused

// RefPolicy decides who may change which branches of a store. A deployment
// plugs one in with [Server.WithRefPolicy]; without one, [AllowAllBranches]
// applies. See docs/branch-policies.md.
//
// protovcs never interprets the data a policy works with. It carries three
// pieces of it and hands them to the policy:
//
//   - token policy data, which the issuer put in the caller's store token;
//   - store policy data, kept on the store's record;
//   - branch policy data, kept on each ref and written in the same
//     compare-and-swap as the ref's commit.
//
// A policy never writes storage. It answers whether a change is allowed and,
// for a create or move, what the branch's policy data should be afterwards.
// Any error it returns refuses the change, and reaches the caller wrapped in
// [ErrBranchRefused].
//
// Access levels are checked before a policy is asked. A policy only narrows
// what a write token may do.
type RefPolicy interface {
	// UpdateBranch decides a create, move or delete of one branch, and returns
	// the branch policy data to store with it. A delete ignores the data.
	UpdateBranch(ctx context.Context, u BranchUpdate) ([]byte, error)

	// SetBranchPolicyData decides a change to one branch's policy data that
	// does not move it.
	SetBranchPolicyData(ctx context.Context, c BranchPolicyChange) error
}

// Caller is who is asking, as far as a [RefPolicy] is concerned.
//
// The zero value is a caller whose token carries no policy data, which is
// what a token minted before branch policies existed looks like.
type Caller struct {
	tokenPolicyData []byte
}

// NewCaller returns a caller whose token carries tokenPolicyData. A host
// builds one from the caller's verified token; connectserver does this from
// storetoken.Claims.
func NewCaller(tokenPolicyData []byte) Caller {
	return Caller{tokenPolicyData: append([]byte(nil), tokenPolicyData...)}
}

// TokenPolicyData is the policy data the caller's token carries.
func (c Caller) TokenPolicyData() []byte { return c.tokenPolicyData }

// BranchUpdate is a create, move or delete a [RefPolicy] is asked about.
type BranchUpdate struct {
	caller          Caller
	storePolicyData []byte
	name            []byte
	exists          bool
	current         []byte
	delete          bool
}

// Caller is who asked.
func (u BranchUpdate) Caller() Caller { return u.caller }

// StorePolicyData is the store's policy data.
func (u BranchUpdate) StorePolicyData() []byte { return u.storePolicyData }

// Name is the branch's ref name, the keyed hash the client sent.
func (u BranchUpdate) Name() []byte { return u.name }

// Exists reports whether the branch exists. False means this is a create.
func (u BranchUpdate) Exists() bool { return u.exists }

// CurrentPolicyData is the branch's policy data now. Empty for a create.
func (u BranchUpdate) CurrentPolicyData() []byte { return u.current }

// Delete reports whether this removes the branch.
func (u BranchUpdate) Delete() bool { return u.delete }

// BranchPolicyChange is a change to one branch's policy data that a
// [RefPolicy] is asked about.
type BranchPolicyChange struct {
	caller          Caller
	storePolicyData []byte
	name            []byte
	current         []byte
	next            []byte
}

// Caller is who asked.
func (c BranchPolicyChange) Caller() Caller { return c.caller }

// StorePolicyData is the store's policy data.
func (c BranchPolicyChange) StorePolicyData() []byte { return c.storePolicyData }

// Name is the branch's ref name.
func (c BranchPolicyChange) Name() []byte { return c.name }

// CurrentPolicyData is the branch's policy data now.
func (c BranchPolicyChange) CurrentPolicyData() []byte { return c.current }

// NextPolicyData is the policy data the caller asked for.
func (c BranchPolicyChange) NextPolicyData() []byte { return c.next }

// AllowAllBranches is the policy a server has unless given another: any
// caller with write access may create, move and delete any branch, and no
// branch carries policy data.
type AllowAllBranches struct{}

var _ RefPolicy = AllowAllBranches{}

// UpdateBranch allows every change and keeps whatever data the branch has.
func (AllowAllBranches) UpdateBranch(_ context.Context, u BranchUpdate) ([]byte, error) {
	return u.CurrentPolicyData(), nil
}

// SetBranchPolicyData refuses, because this policy reads no branch data and a
// caller setting some has mistaken which policy the server runs.
func (AllowAllBranches) SetBranchPolicyData(context.Context, BranchPolicyChange) error {
	return errors.New("this server's branch policy keeps no branch data")
}

// refused wraps a policy's error so it matches [ErrBranchRefused].
func refused(err error) error {
	if errors.Is(err, ErrBranchRefused) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrBranchRefused, err)
}
