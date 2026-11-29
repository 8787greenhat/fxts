# 4. Scopes come from the role, at issue and again at refresh

Status: accepted.

## Context

`GET /accounts`, `PUT /accounts`, `GET /orders` and `POST /orders` all need a
Bearer token, and a bare valid access token is what the `/users/me` routes accept.
Trading those four endpoints on the same credential as the account profile means one
leaked token — from a log, a browser extension, a crash dump — exposes order
placement, which moves money.

There was also a second question: the gateway has two roles (`user`, `admin`) and
`fxts_trading` distinguishes `GATEWAY_USER` from `GATEWAY_ADMIN` on the wire, so the
scope table could either encode the role difference or not. Trading already answers
the question that matters there: only `RISK_ENGINE` may `FORCE_CLOSE`
(`docs/adr/fxts_gateway/0011` in that repository), so an admin source buys no extra power beyond
attribution.

## Decision

An access token carries a `scope` claim, and `internal/model/scope.go` is the whole
table:

| Scope            | Endpoint        |
| ---------------- | --------------- |
| `orders:read`    | `GET /orders`   |
| `orders:write`   | `POST /orders`  |
| `accounts:read`  | `GET /accounts` |
| `accounts:write` | `PUT /accounts` |

Both roles get all four, because the difference between them is attribution on a
published command, not what they may do with their own accounts:

```go
func ScopesForRole(role string) []string {
	switch role {
	case RoleUser, RoleAdmin:
		return []string{ScopeOrdersRead, ScopeOrdersWrite, ScopeAccountsRead, ScopeAccountsWrite}
	default:
		return nil
	}
}
```

An unrecognized role gets **no** scopes. The `users` table's `CHECK` makes that
unreachable today; it stays a rule instead of a default so a future role cannot
inherit access by being spelled newly.

Where the claim comes from, in order:

1. `POST /auth/login` loads the user row — it has to, for the password and the
   status — and derives `scope` from `users.role` at issue.
2. `POST /auth/refresh` loads the user row again and re-derives it, so a role change
   reaches the caller at the next rotation instead of persisting inside a token for
   seven days. Refresh also refuses a `suspended` user **before** it rotates the
   token pair.
3. `VerifyAccessToken` returns `(userID, scopes, error)`; `requireScope` checks one
   scope per endpoint and answers `403 scope_missing` when the token lacks it.

`/users/me` and the auth endpoints stay scope-free: changing your own email or
password is not something a scope should gate, and a token that has none is still a
token the caller owns.

## Consequences

- A leaked token that never got scopes — issued before this existed, or by a path that
  omits them — cannot place orders. Checking one named scope per endpoint means the
  default is refusal.
- Revoking scopes from a live token still needs either a claim comparison or a deny
  list, which is the same unbuilt item as revoking a live access token after a
  password change (`docs/fxts_gateway/TODO.md`). Scopes narrow what a token can do, not how long it
  lives.
- The role is read twice, at login and at refresh, from the gateway's own `users` row.
  That is also where `source` comes from on the write path: `account_bindings` is
  joined to `users` once per publish to get role and status together, so a suspended
  user is refused on `POST /orders` (`403 user_suspended`) and the role becomes
  `GATEWAY_USER` or `GATEWAY_ADMIN` in the envelope. An unrecognized role fails closed
  with `500 internal_error` rather than publishing an unknown source, because trading
  would reject that anyway — after the order had been accepted into a topic.
- Nothing in this repository answers any endpoint on an unknown scope: the scope set is
  a closed table, and `docs/fxts_gateway/API.md` lists it.
