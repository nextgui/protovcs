package server_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	protovcs "github.com/nextgui/protovcs"
	testpb "github.com/nextgui/protovcs/proto/protovcs/testpb"
	pb "github.com/nextgui/protovcs/proto/protovcs/v1"
	"github.com/nextgui/protovcs/server"
)

var (
	mainRef     = []byte("main-ref-name")
	proposalRef = []byte("proposal-ref-name")
)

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

// A caller without the claim cannot move, create or delete a protected
// branch, and can do all three to a branch that is not protected.
func TestOnlyAnyRefChangesAProtectedBranch(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, nil)
	if _, err := s.ProtectRefs(ctx, storeID, server.AnyRef, [][]byte{mainRef}, nil); err != nil {
		t.Fatalf("ProtectRefs: %v", err)
	}
	c1 := putCommit(t, s, 1)
	c2 := putCommit(t, s, 2, c1)

	// Create.
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, server.UnprotectedRefsOnly); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("creating a protected branch without the claim returned %v, want ErrProtectedRef", err)
	}
	head, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, server.AnyRef)
	if err != nil {
		t.Fatalf("creating a protected branch with the claim: %v", err)
	}
	// Move.
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c2, head.CASToken, false, server.UnprotectedRefsOnly); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("moving a protected branch without the claim returned %v, want ErrProtectedRef", err)
	}
	// Delete.
	if _, err := s.UpdateRef(ctx, storeID, mainRef, protovcs.CommitID{}, head.CASToken, false, server.UnprotectedRefsOnly); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("deleting a protected branch without the claim returned %v, want ErrProtectedRef", err)
	}
	refs, err := s.ListRefs(ctx, storeID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Commit != c1 {
		t.Fatalf("after refused changes the refs are %+v, want main at c1", refs)
	}

	// The same caller creates, moves and deletes a branch that is not
	// protected.
	p, err := s.UpdateRef(ctx, storeID, proposalRef, c1, "", false, server.UnprotectedRefsOnly)
	if err != nil {
		t.Fatalf("creating an unprotected branch: %v", err)
	}
	if p, err = s.UpdateRef(ctx, storeID, proposalRef, c2, p.CASToken, false, server.UnprotectedRefsOnly); err != nil {
		t.Fatalf("moving an unprotected branch: %v", err)
	}
	if _, err := s.UpdateRef(ctx, storeID, proposalRef, protovcs.CommitID{}, p.CASToken, false, server.UnprotectedRefsOnly); err != nil {
		t.Fatalf("deleting an unprotected branch: %v", err)
	}

	// And with the claim, the protected branch moves.
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c2, head.CASToken, false, server.AnyRef); err != nil {
		t.Fatalf("moving a protected branch with the claim: %v", err)
	}
}

// Changing the list needs the claim in both directions, so a token without it
// can neither lock a branch nor unlock one.
func TestProtectRefsNeedsTheClaim(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, nil)

	if _, err := s.ProtectRefs(ctx, storeID, server.UnprotectedRefsOnly, [][]byte{mainRef}, nil); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("protecting without the claim returned %v, want ErrProtectedRef", err)
	}
	if _, err := s.ProtectRefs(ctx, storeID, server.AnyRef, [][]byte{mainRef}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ProtectRefs(ctx, storeID, server.UnprotectedRefsOnly, nil, [][]byte{mainRef}); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("unprotecting without the claim returned %v, want ErrProtectedRef", err)
	}
	store, err := s.GetStore(ctx, storeID)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.GetProtectedRefs(); len(got) != 1 || !bytes.Equal(got[0], mainRef) {
		t.Fatalf("protected refs are %q, want just main", got)
	}
}

func TestProtectRefsAddsRemovesAndDeduplicates(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, nil)

	got, err := s.ProtectRefs(ctx, storeID, server.AnyRef, [][]byte{proposalRef, mainRef, mainRef}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !bytes.Equal(got[0], mainRef) || !bytes.Equal(got[1], proposalRef) {
		t.Fatalf("after protecting two names the list is %q", got)
	}
	got, err = s.ProtectRefs(ctx, storeID, server.AnyRef, nil, [][]byte{proposalRef, []byte("never-protected")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !bytes.Equal(got[0], mainRef) {
		t.Fatalf("after unprotecting one the list is %q", got)
	}
}

func TestProtectRefsIsBounded(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, nil)

	if _, err := s.ProtectRefs(ctx, storeID, server.AnyRef, [][]byte{{}}, nil); !errors.Is(err, server.ErrBadProtectedRef) {
		t.Fatalf("an empty name returned %v, want ErrBadProtectedRef", err)
	}
	if _, err := s.ProtectRefs(ctx, storeID, server.AnyRef, [][]byte{make([]byte, server.MaxProtectedRefLen+1)}, nil); !errors.Is(err, server.ErrBadProtectedRef) {
		t.Fatalf("a long name returned %v, want ErrBadProtectedRef", err)
	}
	var many [][]byte
	for i := 0; i <= server.MaxProtectedRefs; i++ {
		many = append(many, []byte{byte(i) + 1})
	}
	if _, err := s.ProtectRefs(ctx, storeID, server.AnyRef, many, nil); !errors.Is(err, server.ErrQuotaExceeded) {
		t.Fatalf("protecting %d names returned %v, want ErrQuotaExceeded", len(many), err)
	}
}

// A store can be created with its list already set, and one created without a
// list, as every store before this field existed was, protects nothing.
func TestCreateStoreSetsTheProtectedList(t *testing.T) {
	ctx := context.Background()
	s := server.New(server.NewMemStorage())
	if _, err := s.CreateStore(ctx, &pb.CreateStoreRequest{StoreId: storeID, ProtectedRefs: [][]byte{mainRef}}); err != nil {
		t.Fatal(err)
	}
	c1 := putCommit(t, s, 1)
	if _, err := s.UpdateRef(ctx, storeID, mainRef, c1, "", false, server.UnprotectedRefsOnly); !errors.Is(err, server.ErrProtectedRef) {
		t.Fatalf("a branch protected at creation was created without the claim: %v", err)
	}

	old, _ := newServer(t, nil)
	c := putCommit(t, old, 1)
	if _, err := old.UpdateRef(ctx, storeID, mainRef, c, "", false, server.UnprotectedRefsOnly); err != nil {
		t.Fatalf("a store with no list refused an ordinary write: %v", err)
	}
}

// A client over the in-process transport registers a branch by name. A client
// without the claim can then write a proposal branch and cannot write main.
func TestStoreProtectBranches(t *testing.T) {
	ctx := context.Background()
	s, _ := newServer(t, &pb.Quota{MaxBytes: 1 << 20})

	owner := clientStoreOver(t, s.Transport(storeID))
	if _, err := owner.Branch("main").Write(ctx, protovcs.CommitMeta{Title: "first"}, &testpb.Store{Records: sampleRecords(2)}); err != nil {
		t.Fatalf("owner writing main: %v", err)
	}
	if err := owner.ProtectBranches(ctx, "main"); err != nil {
		t.Fatalf("ProtectBranches: %v", err)
	}

	agent := clientStoreOver(t, s.TransportAs(storeID, server.UnprotectedRefsOnly))
	if _, err := agent.Branch("proposals/1").Write(ctx, protovcs.CommitMeta{Title: "proposal"}, &testpb.Store{Records: sampleRecords(3)}); err != nil {
		t.Fatalf("agent writing a proposal branch: %v", err)
	}
	if _, err := agent.Branch("main").Write(ctx, protovcs.CommitMeta{Title: "sneaky"}, &testpb.Store{Records: sampleRecords(4)}); !errors.Is(err, protovcs.ErrProtectedRef) {
		t.Fatalf("agent writing main returned %v, want ErrProtectedRef", err)
	}
	if err := agent.Branch("main").Delete(ctx); !errors.Is(err, protovcs.ErrProtectedRef) {
		t.Fatalf("agent deleting main returned %v, want ErrProtectedRef", err)
	}
	if err := agent.UnprotectBranches(ctx, "main"); !errors.Is(err, protovcs.ErrProtectedRef) {
		t.Fatalf("UnprotectBranches without the claim returned %v, want ErrProtectedRef", err)
	}

	if _, err := owner.Branch("main").Write(ctx, protovcs.CommitMeta{Title: "second"}, &testpb.Store{Records: sampleRecords(5)}); err != nil {
		t.Fatalf("owner writing protected main: %v", err)
	}
}
