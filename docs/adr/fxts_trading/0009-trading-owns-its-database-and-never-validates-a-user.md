# 9. Trading owns its database and never validates a user

Status: accepted.

## Context

`fxts_gateway` owns a `users` table, and the first instinct for a trading service that
receives a `user_id` on every command is to check it against that table. Doing that
means either pointing trading at the gateway's database or copying users into
trading's, and both create a coupling neither service can deploy around:

- Sharing a database means trading can read and write tables it has no business
  touching, and one service's schema change can break the other.
- Copying users means a second source of truth about who exists, with a
  synchronization problem to solve and a staleness window to reason about — for a
  check that buys nothing, because the thing being protected is already protected by
  account ownership.

The thing trading actually needs to know is whether an *account* exists and who owns
it. It does not need to know whether a user exists.

## Decision

Trading gets its own Postgres container, its own database, its own credentials and its
own port. `user_id` is an opaque label, not a foreign key.

- No `users` table, no foreign key to anything outside trading's three tables, no
  lookup of a user id, ever, on any path.
- A command naming a `user_id` that does not exist anywhere is accepted if its
  `account_id` is valid. The gateway is the only thing that knows what a valid user
  is, and it has already decided before it published.
- What is enforced instead is ownership: `CREATE_ACCOUNT` for an `account_id` that
  already belongs to a different `user_id` is refused (`VALIDATION`), and `orders` and
  `closes` reference `accounts`, so every position belongs to an account trading
  created.
- The account is the unit of everything: partition key, lock order, quota, deletion
  guard, event key.

## Consequences

- The compose stack runs trading's Postgres as a separate container on its own port
  and volume, and no test can accidentally reach the gateway's tables — which is the
  practical reason this is a decision rather than a deployment detail.
- Trading cannot answer "does this user exist?" and does not try. `ACCOUNT_NOT_FOUND`
  is the honest answer for an unknown `account_id`; there is no `USER_NOT_FOUND`.
- Deleting a user in the gateway does not delete their accounts here. That is the
  gateway's job to express as `DELETE_ACCOUNT` commands, and trading's guard — open
  orders block a deletion — is what makes an accidental delete safe.
- One account per user is not assumed: `accounts.user_id` is indexed precisely because
  several accounts per user is the expected shape.
- Trust in `user_id` is only ever storage. Nothing in this service authorizes anything
  with it: the one authorization rule here is that `FORCE_CLOSE` requires
  `source=RISK_ENGINE`, which is about the sender of the message, not the user in the
  payload.
