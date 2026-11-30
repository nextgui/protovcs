# Protected branches

**Authors:** Next Generation Interfaces Inc., with Claude Opus 5.5
**Date:** 2026-11-30

A store can mark some of its branches as protected. A write token can move,
create or delete any branch that is not protected. Only a token carrying an
extra claim, `PROTECTED_REFS_ALLOWED`, can change a protected branch or the
list of protected branches. The server enforces this by comparing the bytes of
a ref name against a list it stores. It never needs to read the name.

This document extends the [Access](design.md#access) section of the design.

## Background

A store token names one store and an access level: read, write or admin. Write
access lets the bearer move every branch in the store, because the server
cannot tell branches apart: a branch name reaches it only as a keyed hash
(`UpdateRefRequest.name`) under a key the server does not hold.

Some applications want a client that can propose changes without applying
them. The client writes its work to a branch of its own, and a person reviews
it and moves `main`. Today that rule lives only in client code. Any holder of
a write token can move `main` directly.

## Goals

- A write token without the new claim cannot move, create or delete a
  protected branch.
- The same token can still move every other branch, so it can upload a
  proposal.
- Changing which branches are protected needs the claim.
- The server enforces all of this without learning any branch name.
- Tokens and stores that existed before this change keep working.

Not a goal: protecting a branch from a token that carries the claim. The claim
means the bearer is trusted with every branch, as every write token is today.

## Design

### The protected list

`Store.protected_refs` holds the ref names of the protected branches, as the
same bytes a client sends in `UpdateRefRequest.name`. It lives in the store's
record, next to its quota, so it is read in the same lookup `UpdateRef` already
makes.

The list is set two ways:

- `CreateStoreRequest.protected_refs`, by whoever creates the store with an
  admin token.
- `StoreService.ProtectRefs`, which adds and removes names. It needs write
  access and the claim.

The list holds at most 16 names, each 1 to 64 bytes. A ref name is a 32 byte
HMAC, so these limits only stop a caller filling the record with junk.

A client protects a branch by computing its ref name, the way it does before
moving it, and sending that. `Store.ProtectBranch` in the Go client does this.
Because the server compares bytes, a client that protects the wrong name has
protected nothing, and nothing warns it.

### The claim

`StoreToken.protected_refs` is a new enum next to `access`:

| Value | Meaning |
|---|---|
| `PROTECTED_REFS_UNSPECIFIED` | Treated as denied. Every token minted before this field existed carries it. |
| `PROTECTED_REFS_DENIED` | The bearer cannot change a protected branch. |
| `PROTECTED_REFS_ALLOWED` | The bearer can, if it also has write access. |

An enum rather than a bool, so that "not stated" and "denied" are separate
values in a log.

`storetoken.Issuer.Issue` takes an option, `storetoken.WithProtectedRefs()`,
that sets the claim. It refuses the option on a token below write access,
because the claim does nothing without write. `Verifier.Verify` returns it in
`Claims.ProtectedRefs`.

An issuer decides who gets the claim. The intended split is: a person's own
signed-in session gets it, and an agent, a command-line tool or a connected
app gets a write token without it.

### The gate

The check is in the server core, `server.Server`, not in the Connect handler's
per-method table. It needs the store's protected list, which the handler does
not have. A host that serves the methods its own way gets the check as long as
it passes the caller's authority through.

`Server.UpdateRef` and `Server.ProtectRefs` take a `server.RefAuthority`:

- `server.UnprotectedRefsOnly`, the zero value, refuses any change to a
  protected name with `server.ErrProtectedRef`.
- `server.AnyRef` allows it.

`connectserver.RefAuthorityOf(claims)` turns verified claims into one of these.
`connectserver.Store.UpdateRef` and `ProtectRefs` take the claims as a
parameter, so a host cannot call them without deciding. `ErrProtectedRef`
reaches a client as `PermissionDenied`.

`UpdateRef` is the only method that changes a ref. Creating a branch and
deleting one are both `UpdateRef` calls, so one check covers move, create and
delete. `connectserver.StoreAccess` gains `ProtectRefs` at write; `UpdateRef`
stays at write.

The open authenticator (`connectserver.Open`) returns claims with the claim
set, since it already serves everything.

The in-process transport, `Server.Transport`, uses `AnyRef`. It is for the
host itself and for tests, and nothing outside the process reaches it.

### Races

`UpdateRef` reads the protected list, then moves the ref. A `ProtectRefs` call
that lands between the two does not stop that move. The outcome is the same as
if the move had finished first, which a caller cannot tell apart. Removing a
name needs the claim, so a token without it cannot race a name off the list.

### Stores and tokens created before this

A store created before this change has an empty list, so nothing in it is
protected and every write token behaves as before. The owner's client
registers its protected branches the first time it opens the store with a
token carrying the claim. Until then the store is as open as it was.

A token minted before this change has `PROTECTED_REFS_UNSPECIFIED`. It keeps
working on unprotected branches. On a store whose owner has registered `main`,
it cannot move `main` until its holder mints a new token, at most an hour
later.

## Alternatives not taken

| Alternative | Why not |
|---|---|
| A token naming the one branch it may move | The requester supplies the ref name, so a requester asking for a token could name `main`'s hash. The issuer cannot read names either, so it cannot refuse. |
| The check in the Connect handler's access table | The table maps a method to a level. It cannot see the store's list. |
| A separate access level between write and admin | Levels are ordered. Admin would then imply the claim, and a service that holds admin to create stores would also be trusted with every branch. |
