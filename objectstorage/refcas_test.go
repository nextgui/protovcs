package objectstorage_test

import (
	"context"
	"errors"
	"testing"

	protovcs "github.com/nextgui/protovcs"
	"github.com/nextgui/protovcs/objectstorage"
	pb "github.com/nextgui/protovcs/proto/protovcs/v1"
	"github.com/nextgui/protovcs/server"
)

type hookBucket struct {
	objectstorage.Bucket
	onDelete func(key string)
	onPutIf  func(key string, data []byte, expected int64) (int64, error, bool)
}

func (h *hookBucket) DeleteIfGeneration(ctx context.Context, key string, expected int64) error {
	if f := h.onDelete; f != nil {
		h.onDelete = nil
		f(key)
	}
	return h.Bucket.DeleteIfGeneration(ctx, key, expected)
}

func (h *hookBucket) Delete(ctx context.Context, key string) error {
	if f := h.onDelete; f != nil {
		h.onDelete = nil
		f(key)
	}
	return h.Bucket.Delete(ctx, key)
}

func (h *hookBucket) PutIfGeneration(ctx context.Context, key string, data []byte, expected int64) (int64, error) {
	if f := h.onPutIf; f != nil {
		if gen, err, handled := f(key, data, expected); handled {
			h.onPutIf = nil
			return gen, err
		}
	}
	return h.Bucket.PutIfGeneration(ctx, key, data, expected)
}

func openDir(t *testing.T) *objectstorage.DirBucket {
	t.Helper()
	b, err := objectstorage.OpenDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func casCommit(t *testing.T, srv *server.Server, n byte, parents ...protovcs.CommitID) protovcs.CommitID {
	t.Helper()
	c := &pb.Commit{FormatVersion: protovcs.FormatVersion, NamingNonce: []byte{n}}
	for _, p := range parents {
		c.Parents = append(c.Parents, p.Bytes())
	}
	id, err := srv.PutCommit(context.Background(), storeID, "", c)
	if err != nil {
		t.Fatalf("PutCommit: %v", err)
	}
	return id
}

func TestDeletingABranchIsCompareAndSwap(t *testing.T) {
	ctx := context.Background()
	hb := &hookBucket{Bucket: openDir(t)}
	srv, st := newServer(t, hb, &pb.Quota{})
	main := []byte("main")
	c1 := casCommit(t, srv, 1)
	c2 := casCommit(t, srv, 2, c1)
	ref, err := srv.UpdateRef(ctx, storeID, main, c1, "", false, server.Caller{})
	if err != nil {
		t.Fatal(err)
	}

	hb.onDelete = func(key string) {
		// Another writer fast-forwards main to c2 with the same token.
		if _, err := st.UpdateRef(ctx, storeID, main, c2, ref.CASToken, false, nil); err != nil {
			t.Errorf("concurrent move: %v", err)
		}
	}
	_, err = srv.UpdateRef(ctx, storeID, main, protovcs.CommitID{}, ref.CASToken, false, server.Caller{})
	refs, _ := srv.ListRefs(ctx, storeID)
	if err == nil && len(refs) == 0 {
		t.Errorf("a delete with a stale token succeeded and removed the branch another writer had just moved to %s", c2)
	}
}

func TestATokenForADeletedBranchDoesNotMatchANewOne(t *testing.T) {
	ctx := context.Background()
	srv, _ := newServer(t, openDir(t), &pb.Quota{})
	main := []byte("main")
	c1 := casCommit(t, srv, 1)
	c2 := casCommit(t, srv, 2)
	c3 := casCommit(t, srv, 3, c1)

	old, err := srv.UpdateRef(ctx, storeID, main, c1, "", false, server.Caller{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateRef(ctx, storeID, main, protovcs.CommitID{}, old.CASToken, false, server.Caller{}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateRef(ctx, storeID, main, c2, "", false, server.Caller{}); err != nil {
		t.Fatal(err)
	}
	// A writer still holding the first branch's token.
	if _, err := srv.UpdateRef(ctx, storeID, main, c3, old.CASToken, true, server.Caller{}); !errors.Is(err, protovcs.ErrRaceLost) {
		t.Errorf("a token from the deleted branch moved the new one: err=%v", err)
	}
}

// Branch policy data is stored in the ref object with the commit, so it reads
// back with it, and a move under a stale CAS token cannot replace it. A ref
// with no data stays a bare commit id, which is how every ref written before
// branch policies existed reads.
func TestRefPolicyDataIsStoredWithTheCommit(t *testing.T) {
	ctx := context.Background()
	srv, st := newServer(t, openDir(t), &pb.Quota{})
	main, proposal := []byte("main"), []byte("proposal")
	c1 := casCommit(t, srv, 1)
	c2 := casCommit(t, srv, 2, c1)

	plain, err := st.UpdateRef(ctx, storeID, main, c1, "", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := st.GetRef(ctx, storeID, main)
	if err != nil || !ok || got.Commit != c1 || len(got.PolicyData) != 0 {
		t.Fatalf("a ref with no data reads as %+v, %v, %v", got, ok, err)
	}
	if got.CASToken != plain.CASToken {
		t.Fatalf("GetRef CAS token %q, UpdateRef returned %q", got.CASToken, plain.CASToken)
	}

	stamped, err := st.UpdateRef(ctx, storeID, proposal, c1, "", false, []byte("owner g1"))
	if err != nil {
		t.Fatal(err)
	}
	got, _, err = st.GetRef(ctx, storeID, proposal)
	if err != nil || got.Commit != c1 || string(got.PolicyData) != "owner g1" {
		t.Fatalf("a stamped ref reads as %+v, %v", got, err)
	}
	refs, err := st.ListRefs(ctx, storeID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range refs {
		if string(r.Name) == "proposal" && string(r.PolicyData) != "owner g1" {
			t.Fatalf("ListRefs reads the stamp as %q", r.PolicyData)
		}
	}

	moved, err := st.UpdateRef(ctx, storeID, proposal, c2, stamped.CASToken, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateRef(ctx, storeID, proposal, c2, stamped.CASToken, true, []byte("stale")); !errors.Is(err, protovcs.ErrRaceLost) {
		t.Fatalf("a stale write of policy data returned %v, want ErrRaceLost", err)
	}
	got, _, _ = st.GetRef(ctx, storeID, proposal)
	if got.Commit != c2 || len(got.PolicyData) != 0 || got.CASToken != moved.CASToken {
		t.Fatalf("after a move clearing the data the ref is %+v", got)
	}
}
