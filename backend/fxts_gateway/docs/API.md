# API

Plain HTTP, JSON both ways, no path prefix. nginx sits in front and terminates
TLS; the gateway itself never reads `X-Forwarded-For` or `X-Forwarded-Proto`.

## Content type

Requests with a body must send `Content-Type: application/json`. A wrong type is
`400 invalid_content_type` rather than a confusing parse failure. Bodies are
capped at 1 MiB, must be a JSON object, and must name at least one field.

Each endpoint accepts exactly the fields it documents. Anything else — a
`role`, a `status`, an `id` — is refused with `400 field_not_allowed`, so a
client cannot ask to be an admin and cannot rewrite a field the server owns.

## Authentication

`POST /auth/login` returns a pair:

```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "token_type": "Bearer",
  "expires_in": 900
}
```

The access token goes in `Authorization: Bearer <access_token>` on every
`/users/me` route, and lives for 15 minutes. The refresh token belongs only to
`POST /auth/refresh` and `POST /auth/logout`, in the JSON body; it is not a
bearer token and presenting it as one gets `401 token_invalid`.

Signing keys are separate per token type, so a refresh token can never verify as
an access token even if its claims are rewritten. `docs/AUTH.md` has the details.

## Endpoints

### POST /users

Public signup. Anyone can create an account, and the account is always a `user`:
`role` and `status` are not accepted here, and `admin` accounts exist only from
the startup seed.

```json
{"username": "alice", "password": "correct horse battery", "email": "Alice@Example.com"}
```

`201` with the account view:

```json
{
  "id": "01a202ba-db7d-7422-9a48-72b9239f4ee4",
  "username": "alice",
  "email": "Alice@Example.com",
  "role": "user",
  "status": "active",
  "created_at": "2026-11-22T10:04:11Z",
  "updated_at": "2026-11-22T10:04:11Z"
}
```

Username is normalized to lowercase before it is stored and matched, so `Alice`
and `alice` are the same account. Email is stored exactly as given, and
uniqueness compares it lowercased, so `Alice@Example.com` and
`alice@example.com` collide. Passwords are 8 to 72 characters with no complexity
rule — length is the only thing bcrypt actually cares about.

Failures: `422 validation_failed`, `409 duplicate_username`, `409 duplicate_email`.

### POST /auth/login

```json
{"username": "alice", "password": "correct horse battery"}
```

`200` with a token pair. The username is matched case-insensitively. A wrong
username and a wrong password produce the identical `401 invalid_credentials`,
and the server spends the same time on both, so the response cannot confirm
which accounts exist. A missing `username` or `password` field is the different
case, and answers `422 validation_failed`: that is a malformed request, not a
failed guess. A suspended account answers `403 account_suspended`.

Logging in replaces the user's refresh token. The token from an earlier session
stops working: it is not revoked by a call, it simply stops being current.

### POST /auth/refresh

```json
{"refresh_token": "eyJhbGciOi..."}
```

`200` with a new pair. Rotation is compare-and-swap on the stored token id, so
only one of several concurrent refreshes wins; the losers get
`401 refresh_token_invalid` and nothing is revoked. The new refresh token has a
fresh 7 days, which is what keeps an active client logged in indefinitely.

### POST /auth/logout

```json
{"refresh_token": "eyJhbGciOi..."}
```

`204` with no body. It answers `204` whether or not that token is still stored,
so a client can always clean up. The access token is untouched and stays valid
until it expires — logout stops refreshes, not the current session.

### GET /users/me

`200` with the account view, including `status`. A suspended account is still
readable, which is how a client finds out why its writes started failing. The
access token is verified without a database read; loading the row is what
reports a deleted account, and that is `401 user_not_found`.

### PATCH /users/me

Only `username` and `email`, each optional; an omitted field is left alone.
Sending `{}` is `400 empty_body`, and a write on a suspended account is
`403 account_suspended`.

```json
{"username": "bob", "email": "new@example.com"}
```

`200` with the updated view. The `id` never changes, which is why renaming an
account does not invalidate its tokens: claims carry the id, not the username.

### PUT /users/me/password

```json
{"current_password": "correct horse battery", "new_password": "brand new password"}
```

`200` with no body, and no new tokens. The current password is required so a
stolen access token cannot take over an account. A wrong current password is
`401 invalid_credentials`, checked before the new password is even inspected.

A successful change revokes the refresh token. The access token in hand stays
valid for up to 15 minutes, and the next thing a client must do is log in again.
That trade-off is spelled out in `docs/AUTH.md`.

### DELETE /users/me

`204` with no body. The account is gone permanently, and its refresh token goes
with it. Suspension does not block deletion: deletion is how a suspended account
gets out.

## Errors

Every failure, including the `404` and `405` produced by the router itself, uses
one envelope:

```json
{"error": {"code": "route_not_found", "message": "no route matches this request"}}
```

| Status | Code                   | Means                                                        |
| ------ | ---------------------- | ------------------------------------------------------------ |
| `400`  | `invalid_content_type` | `Content-Type` is not `application/json`                     |
| `400`  | `malformed_json`       | Body is not a JSON object, is over 1 MiB, or has the wrong shape |
| `400`  | `empty_body`           | Body, or the set of fields in it, is empty                   |
| `400`  | `field_not_allowed`    | A field this endpoint does not accept                        |
| `401`  | `missing_authorization`| No `Authorization: Bearer <token>` header                    |
| `401`  | `token_invalid`        | Bad signature, unknown algorithm, or the wrong token type    |
| `401`  | `token_expired`        | The token's `exp` has passed                                 |
| `401`  | `invalid_credentials`  | Wrong username or wrong password                             |
| `401`  | `refresh_token_invalid`| A refresh token that is not the user's current one           |
| `401`  | `user_not_found`       | A valid token pointing at an account that no longer exists   |
| `403`  | `account_suspended`    | The account exists but writes are blocked                    |
| `404`  | `route_not_found`      | No route matches this path                                   |
| `405`  | `method_not_allowed`   | The path exists but not for this method; `Allow` lists them  |
| `409`  | `duplicate_username`   | Username already taken                                       |
| `409`  | `duplicate_email`      | Email already taken, comparing lowercased                    |
| `422`  | `validation_failed`    | A field failed its rule; the message names the field         |
| `500`  | `internal_error`       | Something the client cannot act on; the detail goes to logs  |

A `500` never repeats the underlying failure in the response. Database errors,
constraint names, and driver messages are logged, not sent.

## Curl recipes

```bash
API=http://127.0.0.1:8080

curl -s -X POST $API/users \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery","email":"alice@example.com"}'

PAIR=$(curl -s -X POST $API/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery"}')
ACC=$(jq -r .access_token <<<"$PAIR")
RF=$(jq -r .refresh_token <<<"$PAIR")

curl -s -H "Authorization: Bearer $ACC" $API/users/me
curl -s -X PATCH $API/users/me -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' -d '{"email":"new@example.com"}'
curl -s -X POST $API/auth/refresh -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X POST $API/auth/logout -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X DELETE -H "Authorization: Bearer $ACC" $API/users/me
```
