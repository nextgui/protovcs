package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	protovcs "github.com/nextgui/protovcs"
	pb "github.com/nextgui/protovcs/proto/protovcs/v1"
)

// ErrProtectedRef is returned when a caller without the protected refs claim
// tries to change a protected branch or the store's list of them. It is
// [protovcs.ErrProtectedRef], so a client over [Server.Transport] matches it
// the same way as one over the network.
var ErrProtectedRef = protovcs.ErrProtectedRef

// MaxProtectedRefs is how many ref names one store may protect.
const MaxProtectedRefs = 16

// MaxProtectedRefLen is the longest ref name a store may protect. A client's
// ref name is a 32 byte HMAC; the limit only stops a caller filling the
// store's record.
const MaxProtectedRefLen = 64

// RefAuthority is whether a caller may change the store's protected branches.
//
// The host decides it from the caller's credentials, usually with
// connectserver.RefAuthorityOf, and passes it to [Server.UpdateRef] and
// [Server.ProtectRefs]. The zero value is the restrictive one, so a host that
// forgets to decide gets refusals rather than a hole.
type RefAuthority int

const (
	// UnprotectedRefsOnly may move, create and delete branches the store does
	// not protect.
	UnprotectedRefsOnly RefAuthority = iota

	// AnyRef may also change protected branches and the list of them.
	AnyRef
)

func (a RefAuthority) String() string {
	switch a {
	case UnprotectedRefsOnly:
		return "unprotected refs only"
	case AnyRef:
		return "any ref"
	default:
		return fmt.Sprintf("RefAuthority(%d)", int(a))
	}
}

// checkRefAuthority refuses a change to name when the store protects it and
// the caller may not.
func checkRefAuthority(store *pb.Store, name []byte, authority RefAuthority) error {
	if authority == AnyRef {
		return nil
	}
	if isProtected(store, name) {
		return ErrProtectedRef
	}
	return nil
}

func isProtected(store *pb.Store, name []byte) bool {
	for _, p := range store.GetProtectedRefs() {
		if bytes.Equal(p, name) {
			return true
		}
	}
	return false
}

// ProtectRefs adds protect to the store's protected branches, then removes
// unprotect, and returns the list that results, in byte order.
//
// It refuses with [ErrProtectedRef] unless authority is [AnyRef], including
// when the request would change nothing, so that a caller learns whether it
// holds the claim. A name of the wrong length is refused, and so is a list
// that would grow past [MaxProtectedRefs].
func (s *Server) ProtectRefs(ctx context.Context, storeID string, authority RefAuthority, protect, unprotect [][]byte) ([][]byte, error) {
	if authority != AnyRef {
		return nil, fmt.Errorf("%w: changing the protected list needs the protected refs claim", ErrProtectedRef)
	}
	for _, name := range append(slices.Clone(protect), unprotect...) {
		if err := checkProtectedName(name); err != nil {
			return nil, err
		}
	}
	store, err := s.storage.Update(ctx, storeID, func(st *pb.Store) error {
		if st.GetState() != pb.Store_STATE_ACTIVE {
			return fmt.Errorf("%w: %s is being deleted", ErrNoSuchStore, storeID)
		}
		next, err := protectedList(st.GetProtectedRefs(), protect, unprotect)
		if err != nil {
			return err
		}
		st.ProtectedRefs = next
		return nil
	})
	if err != nil {
		return nil, err
	}
	return store.GetProtectedRefs(), nil
}

// protectedList returns current with protect added and unprotect removed,
// deduplicated and sorted.
func protectedList(current, protect, unprotect [][]byte) ([][]byte, error) {
	set := map[string]bool{}
	for _, n := range current {
		set[string(n)] = true
	}
	for _, n := range protect {
		set[string(n)] = true
	}
	for _, n := range unprotect {
		delete(set, string(n))
	}
	if len(set) > MaxProtectedRefs {
		return nil, fmt.Errorf("%w: a store protects at most %d branches, and this would make %d",
			ErrQuotaExceeded, MaxProtectedRefs, len(set))
	}
	out := make([][]byte, 0, len(set))
	for n := range set {
		out = append(out, []byte(n))
	}
	slices.SortFunc(out, bytes.Compare)
	return out, nil
}

// ErrBadProtectedRef is returned for a protected ref name that is empty or
// longer than [MaxProtectedRefLen].
var ErrBadProtectedRef = errors.New("protovcs: not a valid ref name to protect")

func checkProtectedName(name []byte) error {
	if len(name) == 0 || len(name) > MaxProtectedRefLen {
		return fmt.Errorf("%w: it is %d bytes, and must be 1 to %d", ErrBadProtectedRef, len(name), MaxProtectedRefLen)
	}
	return nil
}

// initialProtectedRefs validates and normalises CreateStoreRequest.protected_refs.
func initialProtectedRefs(names [][]byte) ([][]byte, error) {
	for _, name := range names {
		if err := checkProtectedName(name); err != nil {
			return nil, err
		}
	}
	list, err := protectedList(nil, names, nil)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, nil
	}
	return list, nil
}
