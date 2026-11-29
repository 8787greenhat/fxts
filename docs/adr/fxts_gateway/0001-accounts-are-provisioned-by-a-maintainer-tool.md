# 1. Accounts are provisioned by a maintainer tool, never over HTTP

Status: accepted.

## Context

A trading account is created in `fxts_trading` by a `CREATE_ACCOUNT` command on
`fx.accounts`. `fxts_gateway` could expose that as `POST /accounts`, and the obvious
shape is one endpoint that mints an id, inserts the binding, and publishes. It works,
and it leaves three problems:

- **The caller decides how much money an account starts with.** `CREATE_ACCOUNT`
  carries a `balance`, which trading also uses to seed quota. A user endpoint either
  hard-codes a number nobody can justify or lets a caller choose it.
- **Nothing confirms it worked.** The command goes on a topic; trading applies it
  later. A `201` over HTTP would be a promise about a future that another service
  owns, and a user who sees `201` and then an empty `GET /accounts` has no way to
  learn whether trading rejected the command.
- **Account ids become user-mintable.** An id a client can choose is an id a client
  can collide with, and the binding table is the ownership record for everything
  else: an account the gateway did not mint is an account whose ownership only the
  gateway's row asserts.

Provisioning also has a step no HTTP request fits: alias uniqueness has to be checked
*before* publishing, because a `CREATE_ACCOUNT` that lands and then collides on the
alias leaves an account nobody can label.

## Decision

There is no `POST /accounts`. `PUT /accounts` renames and nothing else; creation lives
in `cmd/accountctl`, a maintainer's command run by whoever operates the deployment:

```
go run ./cmd/accountctl -username alice -alias "Main account"
```

It does the whole flow in order, and stops before it publishes if any step fails:

1. resolves the user by `-user` (an id) or `-username`, exactly one of the two;
2. mints a UUIDv7 account id;
3. inserts the binding, so a taken alias and an unknown user are both refused before
   anything is published — the foreign key onto `users` is what proves the user
   exists, and there is no status check: an operator provisioning for a suspended
   user is a deliberate decision, not a request;
4. publishes `CREATE_ACCOUNT` to `TOPIC_ACCOUNTS`, with `source: ACCOUNTCTL`;
5. polls `gateway_accounts` through `TRADING_DATABASE_URL` for ten seconds and says
   which way it ended.

The alias is required (`-alias`), and the balance defaults to `1000000` quote with
`-balance` to override. Only an operator can run it, because it reads the gateway
database directly — there is no auth layer to bypass.

A timeout on step 5 is reported as a warning and a zero exit, not a failure: the
command is on the topic and the binding exists, and the consumer may simply not have
reached it. What step 3 guarantees is that the binding was written *first*, so a
publish that fails afterwards leaves an account reading as unprovisioned in
`GET /accounts` — a record of what needs republishing, rather than a deleted id
nobody can recover.

## Consequences

- A user cannot create an account by asking. Provisioning is an operator action with
  an operator's credentials, which is also what makes the seed balance a policy
  decision instead of an input.
- The tool can say whether provisioning worked, because it can look at trading's view
  — a user endpoint cannot make that promise honestly.
- `account_id` is only ever minted here, so every bound account has a gateway-created
  id and a binding row, and `GET /accounts` never has to wonder about an account it
  did not create.
- Provisioning is not a user-facing flow: an admin endpoint that calls this logic is
  the natural next step, and `docs/fxts_gateway/TODO.md` parks it. Deleting an account is parked
  for the same reason — there is no `DELETE_ACCOUNT` command, so a deleted trading
  account would keep its binding.
- `accountctl` needs both databases configured, which is why `config.Load()` validates
  `TRADING_DATABASE_URL` for every entrypoint rather than only the server. See
  `docs/adr/fxts_gateway/0003` for what a published command may promise.
