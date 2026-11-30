package server_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	protovcs "github.com/nextgui/protovcs"
	testpb "github.com/nextgui/protovcs/proto/protovcs/testpb"
	pb "github.com/nextgui/protovcs/proto/protovcs/v1"
	"github.com/nextgui/protovcs/server"
)

// ownerPolicy is a small ownership policy, to exercise the interface.
//
// A token with no policy data is a person's and may do anything. A token whose
// data is a grant id may create branches, which it then owns, and change only
// branches it owns. Branch data is the owning grant; empty means nobody owns
// the branch, so only a person may change it. Only a person may set branch
// data, which is how a branch is locked and reopened.
type ownerPolicy struct {
	asked atomic.Int32
}

func (p *ownerPolicy) UpdateBranch(_ context.Context, u server.BranchUpdate) ([]byte, error) {
	p.asked.Add(1)
	grant := u.Caller().TokenPolicyData()
	switch {
	case len(grant) == 0:
		return u.CurrentPolicyData(), nil
	case !u.Exists():
		return grant, nil
	case string(u.CurrentPolicyData()) == string(grant):
		return grant, nil
	default:
		return nil, errors.New("the branch belongs to another grant, or to nobody")
	}
}

func (p *ownerPolicy) SetBranchPolicyData(_ context.Context, c server.BranchPolicyChange) error {
	if len(c.Caller().TokenPolicyData()) != 0 {
		return errors.New("only a person locks or reopens a branch")
	}
	return nil
}

var (
	person = server.Caller{}
	grant1 = server.NewCaller([]byte("g1"))
	grant2 = server.NewCaller([]byte("g2"))
)

func policyServer(t *testing.T) (*server.Server, *ownerPolicy) {
	t.Helper()
	s, _ := newServer(t, nil)
	p := &ownerPolicy{}
	s.WithRefPolicy(p)
	return s, p
}

func putCommit(t *testing.T, s *server.Server, nonce byte, parents ...protovcs.CommitID) protovcs.CommitID {
	t.Helper()
	c := &pb.Commit{FormatVersion: protovcs.FormatVersion, NamingNonce: []byte{nonce}}
	for _, p := range parents {
		c.Parents = append(c.Parents, p.Bytes())
	}
	id, err := s.PutCommit(context.Background(), storeID, "", c)
	if err != nil {
		t.Fatalf("PutCommit: %v", err)
	}
	return id
}

var (
	mainRef     = []byte("main-ref-name")
	proposalRef = []byte("proposal-ref-name")
)

// A grant's branch is stamped with the grant in the same write that creates
// it. The grant can move and delete its own branch, and cannot change a branch
// a person created or another grant owns.
func TestAPolicyStampsAndGuardsBranches(t *testing.T) {
	ctx := context.Background()
	s, _ := policyServer(t)
	c1 := putCommit(t, s, 1)
	c2 := putCommit(t, s, 2, c1)

	main, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, person)
	if err != nil {
		t.Fatalf("a person creating main: %v", err)
	}
	if len(main.PolicyData) != 0 {
		t.Fatalf("a person's branch is stamped %q", main.PolicyData)
	}

	p, err := s.UpdateRef(ctx, storeID, proposalRef, c1, "", false, grant1)
	if err != nil {
		t.Fatalf("a grant creating a proposal: %v", err)
	}
	if string(p.PolicyData) != "g1" {
		t.Fatalf("the returned ref is stamped %q, want g1", p.PolicyData)
	}
	refs, err := s.ListRefs(ctx, storeID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range refs {
		if string(r.Name) == string(proposalRef) && string(r.PolicyData) != "g1" {
			t.Fatalf("the stored ref is stamped %q, want g1", r.PolicyData)
		}
	}

	if _, err := s.UpdateRef(ctx, storeID, mainRef, c2, main.CASToken, false, grant1); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("a grant moving main returned %v, want ErrBranchRefused", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, mainRef, protovcs.CommitID{}, main.CASToken, false, grant1); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("a grant deleting main returned %v, want ErrBranchRefused", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, proposalRef, c2, p.CASToken, false, grant2); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("another grant moving the proposal returned %v, want ErrBranchRefused", err)
	}

	if p, err = s.UpdateRef(ctx, storeID, proposalRef, c2, p.CASToken, false, grant1); err != nil {
		t.Fatalf("a grant moving its own proposal: %v", err)
	}
	if string(p.PolicyData) != "g1" {
		t.Fatalf("a move lost the stamp: %q", p.PolicyData)
	}
	if _, err := s.UpdateRef(ctx, storeID, proposalRef, protovcs.CommitID{}, p.CASToken, false, grant1); err != nil {
		t.Fatalf("a grant deleting its own proposal: %v", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c2, main.CASToken, false, person); err != nil {
		t.Fatalf("a person moving main: %v", err)
	}
}

// Locking clears the owner, which shuts the grant out. Reopening hands it
// back. Both are compare-and-swap against the state the person reviewed.
func TestLockingAndReopeningABranch(t *testing.T) {
	ctx := context.Background()
	s, _ := policyServer(t)
	c1 := putCommit(t, s, 1)
	c2 := putCommit(t, s, 2, c1)
	c3 := putCommit(t, s, 3, c2)

	p, err := s.UpdateRef(ctx, storeID, proposalRef, c1, "", false, grant1)
	if err != nil {
		t.Fatal(err)
	}
	reviewed := p.CASToken
	if p, err = s.UpdateRef(ctx, storeID, proposalRef, c2, p.CASToken, false, grant1); err != nil {
		t.Fatal(err)
	}

	// The grant pushed after the review, so locking the reviewed state fails.
	if _, err := s.SetBranchPolicyData(ctx, storeID, proposalRef, reviewed, nil, person); !errors.Is(err, protovcs.ErrRaceLost) {
		t.Fatalf("locking a stale state returned %v, want ErrRaceLost", err)
	}
	if _, err := s.SetBranchPolicyData(ctx, storeID, proposalRef, p.CASToken, nil, grant1); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("a grant locking returned %v, want ErrBranchRefused", err)
	}
	locked, err := s.SetBranchPolicyData(ctx, storeID, proposalRef, p.CASToken, nil, person)
	if err != nil {
		t.Fatalf("a person locking: %v", err)
	}
	if locked.Commit != c2 || len(locked.PolicyData) != 0 || locked.CASToken == p.CASToken {
		t.Fatalf("after locking the ref is %+v, want c2, no data and a new CAS token", locked)
	}
	if _, err := s.UpdateRef(ctx, storeID, proposalRef, c3, locked.CASToken, false, grant1); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("a grant moving a locked proposal returned %v, want ErrBranchRefused", err)
	}

	reopened, err := s.SetBranchPolicyData(ctx, storeID, proposalRef, locked.CASToken, []byte("g1"), person)
	if err != nil {
		t.Fatalf("a person reopening: %v", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, proposalRef, c3, reopened.CASToken, false, grant1); err != nil {
		t.Fatalf("a grant moving its reopened proposal: %v", err)
	}
}

// A caller who did not see the current state loses the race before the policy
// is asked, so a refusal never describes a state the caller did not see, and a
// create racing a delete cannot slip past the policy.
func TestARaceIsReportedBeforeThePolicyIsAsked(t *testing.T) {
	ctx := context.Background()
	s, p := policyServer(t)
	c1 := putCommit(t, s, 1)
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, person); err != nil {
		t.Fatal(err)
	}
	before := p.asked.Load()
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, grant1); !errors.Is(err, protovcs.ErrRaceLost) {
		t.Fatalf("creating an existing branch returned %v, want ErrRaceLost", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c1, "stale", false, grant1); !errors.Is(err, protovcs.ErrRaceLost) {
		t.Fatalf("a stale CAS token returned %v, want ErrRaceLost", err)
	}
	if got := p.asked.Load(); got != before {
		t.Fatalf("the policy was asked %d times about states the caller did not see", got-before)
	}
}

// Without a policy every write token may change every branch, no branch
// carries data, and a caller setting data is told the server keeps none.
func TestTheDefaultPolicyAllowsEveryChange(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, nil)
	c1 := putCommit(t, s, 1)

	ref, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, grant1)
	if err != nil {
		t.Fatalf("UpdateRef under the default policy: %v", err)
	}
	if len(ref.PolicyData) != 0 {
		t.Fatalf("the default policy stamped %q", ref.PolicyData)
	}
	if _, err := s.SetBranchPolicyData(ctx, storeID, mainRef, ref.CASToken, []byte("x"), person); !errors.Is(err, server.ErrBranchRefused) {
		t.Fatalf("setting data under the default policy returned %v, want ErrBranchRefused", err)
	}
}

func TestCreateStoreKeepsStorePolicyData(t *testing.T) {
	ctx := context.Background()
	s := server.New(server.NewMemStorage())
	store, err := s.CreateStore(ctx, &pb.CreateStoreRequest{StoreId: storeID, StorePolicyData: []byte("rules")})
	if err != nil {
		t.Fatal(err)
	}
	if string(store.GetStorePolicyData()) != "rules" {
		t.Fatalf("store policy data is %q", store.GetStorePolicyData())
	}
}

// Through the client: a grant writes its proposal and cannot write main, and a
// person locks the proposal with Branch.SetPolicyData.
func TestAClientUnderAPolicy(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, &pb.Quota{MaxBytes: 1 << 20})
	s.WithRefPolicy(&ownerPolicy{})

	owner := clientStoreOver(t, s.Transport(storeID))
	if _, err := owner.Branch("main").Write(ctx, protovcs.CommitMeta{Title: "first"}, &testpb.Store{Records: sampleRecords(2)}); err != nil {
		t.Fatalf("a person writing main: %v", err)
	}

	agent := clientStoreOver(t, s.TransportAs(storeID, grant1))
	if _, err := agent.Branch("proposals/1").Write(ctx, protovcs.CommitMeta{Title: "proposal"}, &testpb.Store{Records: sampleRecords(3)}); err != nil {
		t.Fatalf("a grant writing its proposal: %v", err)
	}
	if _, err := agent.Branch("main").Write(ctx, protovcs.CommitMeta{Title: "sneaky"}, &testpb.Store{Records: sampleRecords(4)}); !errors.Is(err, protovcs.ErrBranchRefused) {
		t.Fatalf("a grant writing main returned %v, want ErrBranchRefused", err)
	}

	_, head, err := owner.Branch("proposals/1").Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(head.PolicyData) != "g1" {
		t.Fatalf("the client reads the proposal's policy data as %q, want g1", head.PolicyData)
	}
	if _, err := owner.Branch("proposals/1").SetPolicyData(ctx, head.CASToken, nil); err != nil {
		t.Fatalf("a person locking the proposal: %v", err)
	}
	if _, err := agent.Branch("proposals/1").Write(ctx, protovcs.CommitMeta{Title: "late"}, &testpb.Store{Records: sampleRecords(5)}); !errors.Is(err, protovcs.ErrBranchRefused) {
		t.Fatalf("a grant writing its locked proposal returned %v, want ErrBranchRefused", err)
	}
}
