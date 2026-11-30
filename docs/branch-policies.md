# Branch policies

**Authors:** Next Generation Interfaces Inc., with Claude Opus 5.5
**Date:** 2026-11-30

A protovcs server can run a **branch policy**: a plug-in that decides which
write tokens may create, move and delete which branches. protovcs carries the
data a policy needs, asks the policy before every branch change, and enforces
its answer. It never interprets that data, so each deployment can use its own
scheme. Without a policy, any write token may change any branch, as before.

This document extends the [Access](design.md#access) section of the design.

## Background

A store token names one store and an access level: read, write or admin. Write
access lets the bearer move every branch, because the server cannot tell
branches apart. A branch name reaches it only as a keyed hash
(`UpdateRefRequest.name`), under a key the server does not hold.

Some applications want finer rules. For example, an agent writes proposals on
branches of its own, and only a person moves `main` or decides when a proposal
stops accepting changes.

## Goals

- A deployment decides which tokens may change which branches, without
  changing protovcs.
- A branch never exists, even briefly, without the policy data the policy gave
  it.
- The server still reads no branch names.
- Stores, refs and tokens from before this keep working unchanged.

Not goals:

- Per-branch read access. See [Reads](#reads).
- A built-in scheme beyond the default. Policies live with the deployment.

## Design

### Three pieces of policy data

protovcs carries three byte strings for the policy. It stores them and hands
them over, and never reads them.

| Field | Lives on | Written by | For |
|---|---|---|---|
| `token_policy_data` | `StoreToken` | the token issuer, when minting | who the caller is to the policy, such as a grant id or a role |
| `store_policy_data` | `Store`, the store's record | `CreateStoreRequest`, with an admin token | rules for the whole store, such as a role table |
| `branch_policy_data` | `Ref`, each branch | the server, from the policy's answer | facts about one branch, such as its owner |

`storetoken.WithTokenPolicyData` sets the first, and `storetoken.Claims` returns
it. `ListRefs`, `WatchRefs` and the Go and Rust clients' ref state return the
third, so a client can show, for example, that a branch is locked.

### The interface

`server.RefPolicy`, plugged in with `Server.WithRefPolicy`:

```go
type RefPolicy interface {
	UpdateBranch(ctx context.Context, u BranchUpdate) ([]byte, error)
	SetBranchPolicyData(ctx context.Context, c BranchPolicyChange) error
}
```

- `UpdateBranch` decides a create, move or delete. It sees the caller's token
  policy data, the store's policy data, the ref name, whether the branch exists
  and its current branch policy data. For a create or move it returns the
  branch policy data to store.
- `SetBranchPolicyData` decides a change to a branch's policy data that does not
  move it. The new `StoreService.SetBranchPolicyData` RPC asks for one, under
  compare-and-swap. Locking a proposal is an example.

A policy never writes storage. Any error it returns refuses the change. The
client receives `ErrBranchRefused` (Go) or `ErrorKind::BranchRefused` (Rust),
carried over Connect as `PermissionDenied`.

Access levels are checked first, so a policy only narrows what a write token
may do. `SetBranchPolicyData` needs write access.

The default, `server.AllowAllBranches`, allows every change and keeps no branch
data. It refuses `SetBranchPolicyData`, because a caller setting data has
mistaken which policy the server runs.

### One write, no window

Branch policy data is part of the ref record. It is written in the same
compare-and-swap as the ref's commit, and covered by the ref's `cas_token`:

1. The server reads the ref.
2. If the caller's expected token does not match, the caller lost a race and
   is told so. The policy is not asked about a state the caller never saw.
3. The policy decides, against that state.
4. The server writes the commit and the policy data together, conditional on
   the same token.

A ref that changed between steps 1 and 4, including a change to its policy
data alone, makes the write fail as a lost race. So a decision never applies to
a state it was not made about. A new branch is created with its policy data in
the creating write, with no period under default rules.

In object storage, a ref object holds the commit id followed by the policy
data. A ref with no data is the bare 32-byte commit id, which is the layout
every ref had before.

`store_policy_data` is on the store's record, which is a separate object. It
holds rules that do not change per branch, so nothing has to update it in the
same write as a ref.

### Reads

A policy decides writes only. Chunks are content-addressed and shared between
branches, so a token that may read a store can fetch any chunk whose id it
learns. Hiding a branch from `ListRefs` would hide where it points, not what it
holds. Keeping a branch's contents from a reader needs a separate encryption
key for that branch, chosen by the client. That is outside this design.

### Example schemes

These are policies a deployment could write. protovcs ships none of them.

| Scheme | `token_policy_data` | `branch_policy_data` | `store_policy_data` |
|---|---|---|---|
| Protected list: some branches only for trusted tokens | "trusted" flag | unused | list of protected ref names |
| Ownership: a grant changes the branches it created; a person locks and reopens them | grant id, or "all" | owning grant, or none when locked | unused |
| Allow-list: a token changes the listed branches | ref names, chosen by a trusted client | unused | unused |
| Classes and roles | role | class label | role × class table |
| Signing keys: a change must be signed with the branch's key | unused | the branch's public key | unused |

A token cannot safely name a branch the requester chose, because the requester
supplies the hash and could supply one for a branch it should not touch. The
allow-list scheme works only when a client that is already trusted with those
branches asks for the token.

### Compatibility

- A token minted before this carries no `token_policy_data`. A policy decides
  what that means; one that wants old tokens to keep working treats empty as
  its most trusted caller.
- A ref written before this has no `branch_policy_data`.
- A store created before this has no `store_policy_data`.
- A server with no policy behaves as it did.

### Not built yet

- Changing `store_policy_data` after a store is created.
- Filtering `ListRefs` and `WatchRefs` by policy.
