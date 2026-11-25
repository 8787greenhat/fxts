package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

// newOrderService wires Orders against the in-memory seams, with the rate limit
// wide enough that a test has to ask for the limit to hit it.
func newOrderService() (*Orders, *fakeBindings, *fakeTrading, *fakePublisher) {
	bindings, trading, pub := newFakeBindings(), newFakeTrading(), &fakePublisher{}
	orders, err := NewOrders(bindings, trading, pub, "fx.orders", 100)
	if err != nil {
		panic("NewOrders: " + err.Error())
	}
	return orders, bindings, trading, pub
}

// place is the shortest legal place request for an account.
func place(accountID uuid.UUID) model.OrderCommandRequest {
	return model.OrderCommandRequest{
		Action: model.ActionPlace, AccountID: accountID,
		Symbol: "EURUSD", Side: model.SideBuy, Amount: 1000,
	}
}

// isUUIDv7 checks the version nibble: RFC 9562 puts it in the high half of the
// seventh byte. v7 matters here because trading's idempotency keys and this
// service's paging both rely on ids sorting with time.
func isUUIDv7(id uuid.UUID) bool { return id[6]>>4 == 7 }

// TestSubmitPlacePublishesTheWireContract pins what fxts_trading receives: the
// envelope's type and source, the account id as the partition key, and a payload
// carrying the ids the gateway minted rather than any the caller supplied.
func TestSubmitPlacePublishesTheWireContract(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())

	res, err := orders.Submit(context.Background(), userID, place(accountID))
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if res.Status != model.OrderPending {
		t.Errorf("status = %q, want %q", res.Status, model.OrderPending)
	}
	orderID, err := uuid.Parse(res.OrderID)
	mustNotErr(t, err)
	if !isUUIDv7(orderID) {
		t.Errorf("order_id %q is not UUIDv7; trading's idempotency key has to sort with time", res.OrderID)
	}

	msg := pub.one(t)
	if msg.topic != "fx.orders" {
		t.Errorf("topic = %q, want fx.orders", msg.topic)
	}
	if string(msg.msg.Key) != accountID.String() {
		t.Errorf("key = %q, want the account id so one account's commands stay ordered", string(msg.msg.Key))
	}
	if msg.env.CommandType != model.CmdPlaceOrder {
		t.Errorf("command_type = %q, want %s", msg.env.CommandType, model.CmdPlaceOrder)
	}
	if msg.env.Source != model.SourceGatewayUser {
		t.Errorf("source = %q, want %s", msg.env.Source, model.SourceGatewayUser)
	}
	if msg.env.Timestamp <= 0 || msg.env.Timestamp < time.Now().Add(-time.Minute).UnixNano() {
		t.Errorf("timestamp = %d, want the live clock in nanoseconds", msg.env.Timestamp)
	}
	if msg.env.CommandID == "" || msg.env.CommandID == res.OrderID {
		t.Errorf("command_id = %q, want a fresh id distinct from the order id", msg.env.CommandID)
	}

	var payload model.PlaceOrderPayload
	msg.payload(t, &payload)
	if payload.UserID != userID || payload.AccountID != accountID || payload.OrderID != orderID {
		t.Errorf("payload ids = %+v, want user %v account %v order %v", payload, userID, accountID, orderID)
	}
	if payload.Symbol != "EURUSD" || payload.Side != "BUY" || payload.Amount != 1000 {
		t.Errorf("payload = %+v, want EURUSD/BUY/1000 — trading's side vocabulary is uppercase", payload)
	}
}

// TestSubmitAnswersNothingAboutOutcome: the response is the order id and pending.
// There is no command_id to hand back and no read-back, so nothing in the result
// could claim trading accepted the command. See docs/adr/0003.
func TestSubmitAnswersNothingAboutOutcome(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Balance: "1000.0000000000", Status: "ACTIVE"}

	res, err := orders.Submit(context.Background(), userID, place(accountID))
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	body, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, banned := range []string{"command_id", "account_id", "balance", "created_at", "error"} {
		if strings.Contains(string(body), banned) {
			t.Errorf("response carries %q: %s", banned, body)
		}
	}
	var fields map[string]json.RawMessage
	mustNotErr(t, json.Unmarshal(body, &fields))
	if len(fields) != 2 {
		t.Errorf("response = %s, want order_id and status only", body)
	}
	if trading.calls != 0 {
		t.Errorf("the trading reader was called %d times on a place, want no read-back", trading.calls)
	}
}

// TestSubmitSourceFollowsTheLiveRole is the reason the source is not a claim: a
// demotion recorded in this service's own database changes the next command's
// attribution, and nothing the caller holds has to change. See docs/adr/0004.
func TestSubmitSourceFollowsTheLiveRole(t *testing.T) {
	for _, tc := range []struct {
		role string
		want string
	}{
		{model.RoleUser, model.SourceGatewayUser},
		{model.RoleAdmin, model.SourceGatewayAdmin},
	} {
		userID, accountID := uuid.New(), uuid.New()
		orders, bindings, _, pub := newOrderService()
		bindings.add(accountID, userID, "Main", time.Now())
		bindings.role = tc.role

		if _, err := orders.Submit(context.Background(), userID, place(accountID)); err != nil {
			t.Fatalf("Submit as %s: %v", tc.role, err)
		}
		if got := pub.one(t).env.Source; got != tc.want {
			t.Errorf("role %s published source %q, want %q", tc.role, got, tc.want)
		}
	}
}

// TestSubmitRefusesSuspendedUserWithoutPublishing: a suspension read from the
// binding's user row stops the command, because trading would obey it otherwise.
func TestSubmitRefusesSuspendedUserWithoutPublishing(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	bindings.status = model.StatusSuspended

	if _, err := orders.Submit(context.Background(), userID, place(accountID)); !is(err, ErrUserSuspended) {
		t.Errorf("Submit while suspended = %v, want ErrUserSuspended", err)
	}
	if len(pub.sent) != 0 {
		t.Errorf("a suspended user's command reached the topic: %+v", pub.sent[0].env)
	}
}

// TestSubmitRefusesUnknownRoleWithoutGuessing: recording an invented source would
// put a lie in fxts_trading's audit trail, so the command is not published at all.
func TestSubmitRefusesUnknownRoleWithoutGuessing(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	bindings.role = "AUDITOR"

	if _, err := orders.Submit(context.Background(), userID, place(accountID)); !is(err, ErrRoleUnknown) {
		t.Errorf("Submit with an unmapped role = %v, want ErrRoleUnknown", err)
	}
	if len(pub.sent) != 0 {
		t.Error("a command with no known source was published")
	}
}

// TestSubmitOwnership: an account id is only usable by the user it is bound to, and
// the answer for "not yours" is the answer for "does not exist" so that account ids
// cannot be enumerated through this endpoint.
func TestSubmitOwnership(t *testing.T) {
	stranger, accountID := uuid.New(), uuid.New()
	caller := uuid.New()

	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, stranger, "Theirs", time.Now())

	if _, err := orders.Submit(context.Background(), caller, place(accountID)); !is(err, ErrAccountNotFound) {
		t.Errorf("Submit on someone else's account = %v, want ErrAccountNotFound", err)
	}
	if _, err := orders.Submit(context.Background(), caller, place(uuid.New())); !is(err, ErrAccountNotFound) {
		t.Errorf("Submit on an unbound account = %v, want ErrAccountNotFound", err)
	}
	if len(pub.sent) != 0 {
		t.Error("an unowned account's command was published")
	}
}

// TestSubmitPublishFailureIsTheOneErrorAClientCanActOn: the broker refusing means
// nothing was ordered, and the 503 the handler maps it to says so without
// pretending the command might have landed.
func TestSubmitPublishFailureIsTheOneErrorAClientCanActOn(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	pub.fail = errors.New("broker: topic fx.orders is unavailable")

	_, err := orders.Submit(context.Background(), userID, place(accountID))
	if !is(err, ErrPublishFailed) {
		t.Errorf("Submit with a dead broker = %v, want ErrPublishFailed", err)
	}
	if !strings.Contains(err.Error(), "fx.orders is unavailable") {
		t.Errorf("error %q lost the broker's reason, which is what the log needs", err)
	}
}

// TestSubmitIsRateLimitedPerUser: one runaway client cannot fill the topic, and
// another user is unaffected by their ceiling.
func TestSubmitIsRateLimitedPerUser(t *testing.T) {
	userA, userB, accountA, accountB := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	bindings, trading, pub := newFakeBindings(), newFakeTrading(), &fakePublisher{}
	orders, err := NewOrders(bindings, trading, pub, "fx.orders", 2)
	if err != nil {
		t.Fatalf("NewOrders: %v", err)
	}
	bindings.add(accountA, userA, "A", time.Now())
	bindings.add(accountB, userB, "B", time.Now())

	for i := 0; i < 2; i++ {
		if _, err := orders.Submit(context.Background(), userA, place(accountA)); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}
	if _, err := orders.Submit(context.Background(), userA, place(accountA)); !is(err, ErrTooManyRequests) {
		t.Errorf("third Submit for the same user = %v, want ErrTooManyRequests", err)
	}
	if _, err := orders.Submit(context.Background(), userB, place(accountB)); err != nil {
		t.Errorf("another user's Submit = %v, want success while the first is limited", err)
	}
	if len(pub.sent) != 3 {
		t.Errorf("%d commands published, want the refused one never to reach the topic", len(pub.sent))
	}
}

// TestSubmitRejectsTheOtherActionsShape: each action names the fields it needs and
// refuses the other's. Quietly ignoring them would leave a caller believing a
// request the gateway understood.
func TestSubmitRejectsTheOtherActionsShape(t *testing.T) {
	userID, accountID, orderID := uuid.New(), uuid.New(), uuid.New()
	orders, bindings, trading, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	// The order is real and on the caller's own account, so a request that reaches
	// the ownership check instead of failing on its shape would succeed rather than
	// answering for the wrong reason.
	trading.orderOf[orderID] = accountID

	for _, tc := range []struct {
		name      string
		req       model.OrderCommandRequest
		wantField string
	}{
		{"place with order_id", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: model.SideBuy, Amount: 1, OrderID: orderID}, "order_id"},
		{"close with symbol", model.OrderCommandRequest{Action: model.ActionClose, AccountID: accountID, OrderID: orderID, Symbol: "EURUSD"}, "symbol"},
		{"close with side", model.OrderCommandRequest{Action: model.ActionClose, AccountID: accountID, OrderID: orderID, Side: model.SideBuy}, "side"},
		{"close with amount", model.OrderCommandRequest{Action: model.ActionClose, AccountID: accountID, OrderID: orderID, Amount: 5}, "amount"},
		{"no action", model.OrderCommandRequest{AccountID: accountID, Symbol: "EURUSD", Side: model.SideBuy, Amount: 1}, "action"},
		{"unknown action", model.OrderCommandRequest{Action: "amend", AccountID: accountID}, "action"},
		{"no account", model.OrderCommandRequest{Action: model.ActionPlace, Symbol: "EURUSD", Side: model.SideBuy, Amount: 1}, "account_id"},
		{"close with no order", model.OrderCommandRequest{Action: model.ActionClose, AccountID: accountID}, "order_id"},
	} {
		_, err := orders.Submit(context.Background(), userID, tc.req)
		if !isValidation(err) || !strings.Contains(err.Error(), tc.wantField) {
			t.Errorf("%s = %v, want a validation failure naming %q", tc.name, err, tc.wantField)
		}
	}
	if len(pub.sent) != 0 {
		t.Errorf("%d commands published from refused bodies", len(pub.sent))
	}
}

// TestSubmitRejectsValuesTradingWouldReject: a bad symbol, side or amount fails
// here with something a client can read, instead of landing in a dead-letter queue.
func TestSubmitRejectsValuesTradingWouldReject(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	ctx := context.Background()

	for _, tc := range []struct {
		field string
		req   model.OrderCommandRequest
	}{
		{"symbol", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "eurusd", Side: model.SideBuy, Amount: 1}},
		{"symbol", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EUR", Side: model.SideBuy, Amount: 1}},
		{"symbol", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD1", Side: model.SideBuy, Amount: 1}},
		{"side", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: "long", Amount: 1}},
		{"amount", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: model.SideBuy, Amount: 0}},
		{"amount", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: model.SideBuy, Amount: -5}},
		{"amount", model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: model.SideBuy, Amount: model.MaxOrderAmount + 1}},
	} {
		_, err := orders.Submit(ctx, userID, tc.req)
		if !isValidation(err) || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%+v = %v, want a validation failure naming %q", tc.req, err, tc.field)
		}
	}

	// The ceiling itself is legal, and the side is normalised to trading's spelling.
	req := model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: "SELL", Amount: model.MaxOrderAmount}
	if _, err := orders.Submit(ctx, userID, req); err != nil {
		t.Fatalf("Submit at the ceiling: %v", err)
	}
	var payload model.PlaceOrderPayload
	pub.one(t).payload(t, &payload)
	if payload.Side != "SELL" || payload.Amount != model.MaxOrderAmount {
		t.Errorf("payload = %+v, want SELL at the ceiling", payload)
	}
}

// TestSubmitCloseChecksTheOrderBelongsToTheAccount: order_id and account_id have
// to agree, and an order the caller cannot reach answers what an order that does
// not exist answers, so order ids cannot be probed through this endpoint.
func TestSubmitCloseChecksTheOrderBelongsToTheAccount(t *testing.T) {
	userID, accountID, otherAccount, orderID := uuid.New(), uuid.New(), uuid.New(), uuid.New()

	for _, tc := range []struct {
		name           string
		requestAccount uuid.UUID
		orderOn        uuid.UUID // uuid.Nil() means there is no such order
		wantErr        error
	}{
		{"own order", accountID, accountID, nil},
		{"own order on a second account", otherAccount, otherAccount, nil},
		{"an order on someone else's account", accountID, uuid.New(), ErrOrderNotFound},
		{"an order named with an account the caller does not own", uuid.New(), accountID, ErrAccountNotFound},
		{"no such order", accountID, uuid.Nil(), ErrOrderNotFound},
	} {
		orders, bindings, trading, pub := newOrderService()
		bindings.add(accountID, userID, "Main", time.Now())
		bindings.add(otherAccount, userID, "Second", time.Now())
		if tc.orderOn != uuid.Nil() {
			trading.orderOf[orderID] = tc.orderOn
		}

		req := model.OrderCommandRequest{Action: model.ActionClose, AccountID: tc.requestAccount, OrderID: orderID}
		res, err := orders.Submit(context.Background(), userID, req)
		if tc.wantErr == nil {
			if err != nil {
				t.Errorf("%s: %v, want success", tc.name, err)
			}
			if res.OrderID != orderID.String() {
				t.Errorf("%s reported order_id %q, want the order being closed", tc.name, res.OrderID)
			}
			continue
		}
		if !is(err, tc.wantErr) {
			t.Errorf("%s = %v, want %v", tc.name, err, tc.wantErr)
		}
		if len(pub.sent) != 0 {
			t.Errorf("%s published a command anyway", tc.name)
		}
	}
}

// TestSubmitCloseWhenTheViewIsDown: the order lookup reads fxts_trading, so an
// outage is that service's, and it is not reported as a missing order.
func TestSubmitCloseWhenTheViewIsDown(t *testing.T) {
	userID, accountID, orderID := uuid.New(), uuid.New(), uuid.New()
	orders, bindings, trading, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.fail = errors.New("connection refused")

	_, err := orders.Submit(context.Background(), userID, model.OrderCommandRequest{
		Action: model.ActionClose, AccountID: accountID, OrderID: orderID,
	})
	if !is(err, ErrTradingDown) {
		t.Errorf("close with the view unreachable = %v, want ErrTradingDown", err)
	}
	if is(err, ErrOrderNotFound) {
		t.Errorf("an outage was reported as a missing order: %v", err)
	}
	if len(pub.sent) != 0 {
		t.Error("a close during an outage was published")
	}
}

// TestSubmitCloseMintsItsOwnCloseID: close_id is this service's idempotency key,
// and the order being closed is the one the caller named.
func TestSubmitCloseMintsItsOwnCloseID(t *testing.T) {
	userID, accountID, orderID := uuid.New(), uuid.New(), uuid.New()
	orders, bindings, trading, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.orderOf[orderID] = accountID

	res, err := orders.Submit(context.Background(), userID, model.OrderCommandRequest{
		Action: model.ActionClose, AccountID: accountID, OrderID: orderID,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if res.OrderID != orderID.String() || res.Status != model.OrderPending {
		t.Errorf("result = %+v, want the order being closed and pending", res)
	}

	msg := pub.one(t)
	if msg.env.CommandType != model.CmdCloseOrder {
		t.Errorf("command_type = %q, want %s", msg.env.CommandType, model.CmdCloseOrder)
	}
	var payload model.CloseOrderPayload
	msg.payload(t, &payload)
	if payload.OrderID != orderID || payload.AccountID != accountID || payload.UserID != userID {
		t.Errorf("payload = %+v, want order %v on account %v for user %v", payload, orderID, accountID, userID)
	}
	if payload.CloseID == uuid.Nil() || payload.CloseID == orderID {
		t.Errorf("close_id = %v, want a fresh id distinct from the order", payload.CloseID)
	}
	if string(msg.msg.Key) != accountID.String() {
		t.Errorf("key = %q, want the account id", string(msg.msg.Key))
	}
}

// TestSubmitEveryAttemptGetsAFreshCommandID: command_id is minted per publish
// attempt and never returned, so two identical requests are two commands with
// their own keys rather than a replay of one.
func TestSubmitEveryAttemptGetsAFreshCommandID(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, _, pub := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())

	first, err := orders.Submit(context.Background(), userID, place(accountID))
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	second, err := orders.Submit(context.Background(), userID, place(accountID))
	if err != nil {
		t.Fatalf("Submit again: %v", err)
	}
	if first.OrderID == second.OrderID {
		t.Errorf("both requests reported order_id %q; a client cannot tell them apart", first.OrderID)
	}
	if pub.sent[0].env.CommandID == pub.sent[1].env.CommandID {
		t.Error("both publishes reused one command_id")
	}
}

func TestNewOrdersRequiresItsSeam(t *testing.T) {
	bindings, trading := newFakeBindings(), newFakeTrading()

	if _, err := NewOrders(bindings, trading, &fakePublisher{}, "", 5); err == nil {
		t.Error("NewOrders with no topic accepted, want an error: an endpoint that cannot publish is worse than no endpoint")
	}
	if _, err := NewOrders(bindings, trading, nil, "fx.orders", 5); err == nil {
		t.Error("NewOrders with no publisher accepted, want an error")
	}
}

// TestListReadsTheCallersOwnAccountsOnly: the id set comes from the bindings, so a
// stranger's orders are unreachable even though the view has no user column.
func TestListReadsTheCallersOwnAccountsOnly(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	other := uuid.New()

	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.orders = []repo.TradingOrder{{
		OrderID: uuid.New(), AccountID: other, Symbol: "EURUSD", Side: "BUY", Amount: 1,
		Status: "OPEN", OpenPrice: "1.0850000000", Margin: "10.0000000000",
		CreatedAt: time.Now().UnixNano(),
	}}

	page, err := orders.List(context.Background(), userID, OrderFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("page has %d items, want the row passed through: the SQL does the narrowing", len(page.Items))
	}
	if len(trading.lastQuery.AccountIDs) != 1 || trading.lastQuery.AccountIDs[0] != accountID {
		t.Errorf("query account ids = %v, want only the caller's own %v", trading.lastQuery.AccountIDs, accountID)
	}
}

// TestListRendersTradingsVocabularyAsTheAPIs: uppercase statuses, an uppercase
// side, and a bigint nanosecond timestamp all become what this service answers
// with everywhere else. Money stays a string.
func TestListRendersTradingsVocabularyAsTheAPIs(t *testing.T) {
	userID, accountID, orderID, closeID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	when := time.Date(2026, 5, 4, 3, 2, 1, 500_000, time.UTC)

	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.orders = []repo.TradingOrder{{
		OrderID: orderID, AccountID: accountID, Symbol: "EURUSD", Side: "SELL", Amount: 7,
		Status: "CLOSED", OpenPrice: "1.0850000000", Margin: "10.0000000000", CreatedAt: when.UnixNano(),
		Close: &repo.TradingClose{
			CloseID: closeID, ClosePrice: "1.0900000000", BalanceChange: "-50.0000000000",
			Source: "GATEWAY_USER", CreatedAt: when.Add(time.Minute).UnixNano(),
		},
	}}

	page, err := orders.List(context.Background(), userID, OrderFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	item := page.Items[0]
	if item.Status != model.OrderClosed || item.Side != model.SideSell {
		t.Errorf("status/side = %q/%q, want lowercase", item.Status, item.Side)
	}
	if !item.CreatedAt.Equal(when) {
		t.Errorf("created_at = %v, want %v", item.CreatedAt, when)
	}
	if item.Close == nil {
		t.Fatal("the close was dropped")
	}
	if item.Close.CloseID != closeID.String() || item.Close.Source != "GATEWAY_USER" {
		t.Errorf("close = %+v", item.Close)
	}
	if item.Close.BalanceChange != "-50.0000000000" {
		t.Errorf("balance_change = %q, want trading's decimal string untouched", item.Close.BalanceChange)
	}
	if !item.Close.CreatedAt.Equal(when.Add(time.Minute)) {
		t.Errorf("close.created_at = %v", item.Close.CreatedAt)
	}

	// The API never answers a float for money: every money field is one string, and
	// amount is the one numeric field.
	body, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, field := range []string{"open_price", "margin", "close_price", "balance_change"} {
		if strings.Count(string(body), `"`+field+`":`) != 1 || !strings.Contains(string(body), `"`+field+`":"`) {
			t.Errorf("%s is not exactly one string field: %s", field, body)
		}
	}
	if !strings.Contains(string(body), `"amount":7`) {
		t.Errorf("amount should stay a number: %s", body)
	}
}

// TestListCutsAPageAndPointsAtTheLastRow: one extra row is fetched, which is how a
// next page is known without a second query.
func TestListCutsAPageAndPointsAtTheLastRow(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())

	base := time.Now()
	for i := 0; i < 4; i++ {
		trading.orders = append(trading.orders, repo.TradingOrder{
			OrderID: uuid.New(), AccountID: accountID, Symbol: "EURUSD", Side: "BUY", Amount: 1,
			Status: "OPEN", CreatedAt: base.Add(time.Duration(3-i) * time.Minute).UnixNano(),
		})
	}

	page, err := orders.List(context.Background(), userID, OrderFilter{Limit: 3})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if trading.lastQuery.Limit != 4 {
		t.Errorf("query limit = %d, want 3 plus one to look for a next page", trading.lastQuery.Limit)
	}
	if len(page.Items) != 3 {
		t.Fatalf("page has %d items, want 3", len(page.Items))
	}
	if page.NextCursor == nil {
		t.Fatal("no next_cursor on a full page")
	}
	nanos, orderID, err := decodeCursor(*page.NextCursor)
	if err != nil {
		t.Fatalf("decodeCursor: %v", err)
	}
	last := page.Items[2]
	if nanos != trading.orders[2].CreatedAt {
		t.Errorf("cursor points at %d, want the last row handed to the client (%d)", nanos, trading.orders[2].CreatedAt)
	}
	if orderID.String() != last.OrderID {
		t.Errorf("cursor order_id = %v, want %s", orderID, last.OrderID)
	}

	// A page that came up short has nothing older to offer.
	page, err = orders.List(context.Background(), userID, OrderFilter{Limit: 100})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if page.NextCursor != nil {
		t.Errorf("next_cursor = %q on the last page, want nil", *page.NextCursor)
	}
}

// TestListSendsFiltersToTheQuery pins the translation from query parameters to the
// view's own vocabulary, including the cursor becoming a keyset position.
func TestListSendsFiltersToTheQuery(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	keyNanos := time.Now().Add(-time.Hour).UnixNano()
	keyOrder := uuid.New()

	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())

	_, err := orders.List(context.Background(), userID, OrderFilter{
		AccountID: accountID, Symbol: "EURUSD", Status: model.OrderClosed, Limit: 25,
		Cursor: encodeCursor(keyNanos, keyOrder),
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	q := trading.lastQuery
	if q.Symbol != "EURUSD" || len(q.Statuses) != 1 || q.Statuses[0] != "CLOSED" {
		t.Errorf("query = %+v, want EURUSD and CLOSED", q)
	}
	if q.KeyNanos != keyNanos || q.KeyOrderID != keyOrder {
		t.Errorf("keyset = %d/%v, want %d/%v", q.KeyNanos, q.KeyOrderID, keyNanos, keyOrder)
	}
	if q.Limit != 26 {
		t.Errorf("limit = %d, want 25 plus the probe row", q.Limit)
	}

	// No filters at all: the default page, any status, and the newest position.
	trading.lastQuery = repo.OrdersQuery{}
	if _, err := orders.List(context.Background(), userID, OrderFilter{}); err != nil {
		t.Fatalf("List: %v", err)
	}
	if trading.lastQuery.Limit != defaultOrderLimit+1 || trading.lastQuery.KeyNanos != 0 || trading.lastQuery.Symbol != "" || trading.lastQuery.Statuses != nil {
		t.Errorf("bare query = %+v, want the default limit and no filters", trading.lastQuery)
	}
}

// TestListRefusesBadPaging: a limit or a status nobody can act on is named in the
// error rather than answered with an empty list a client reads as "no orders".
func TestListRefusesBadPaging(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())

	for _, tc := range []struct {
		name   string
		filter OrderFilter
		field  string
	}{
		{"limit zero is the default", OrderFilter{Limit: -1}, "limit"},
		{"limit above the ceiling", OrderFilter{Limit: maxOrderLimit + 1}, "limit"},
		{"status this service cannot report", OrderFilter{Status: "pending"}, "status"},
		{"symbol in lowercase", OrderFilter{Symbol: "eurusd"}, "symbol"},
		{"cursor that is not a cursor", OrderFilter{Cursor: "not-base64-at-all!"}, "cursor"},
		{"cursor with no id", OrderFilter{Cursor: "MTIzNDU="}, "cursor"},
	} {
		_, err := orders.List(context.Background(), userID, tc.filter)
		if !isValidation(err) || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s = %v, want a validation failure naming %q", tc.name, err, tc.field)
		}
		if trading.calls != 0 {
			t.Errorf("%s reached the database anyway", tc.name)
		}
	}
}

// TestListOnAnAccountTheCallerDoesNotOwn: the answer is what an account that does
// not exist answers, so a status filter cannot enumerate account ids.
func TestListOnAnAccountTheCallerDoesNotOwn(t *testing.T) {
	userID := uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(uuid.New(), uuid.New(), "Someone else's", time.Now())

	_, err := orders.List(context.Background(), userID, OrderFilter{AccountID: uuid.New()})
	if !is(err, ErrAccountNotFound) {
		t.Errorf("List on an unowned account = %v, want ErrAccountNotFound", err)
	}
	if trading.calls != 0 {
		t.Error("an unowned account still reached the trading read")
	}
}

// TestListWithoutAccountsIsAnEmptyPage: a user who has never been given an account
// has nothing to see, and an error would make that look like a failure.
func TestListWithoutAccountsIsAnEmptyPage(t *testing.T) {
	orders, _, trading, _ := newOrderService()

	page, err := orders.List(context.Background(), uuid.New(), OrderFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if page.Items == nil || len(page.Items) != 0 {
		t.Errorf("items = %v, want an empty array rather than null", page.Items)
	}
	if trading.calls != 0 {
		t.Error("a user with no accounts still asked fxts_trading for orders")
	}
}

// TestListCoversDeletedAccounts: closing is impossible after deletion, but the
// history is still the caller's, so a deleted account's orders stay readable.
func TestListCoversDeletedAccounts(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Status: "DELETED"}
	trading.orders = []repo.TradingOrder{{
		OrderID: uuid.New(), AccountID: accountID, Symbol: "EURUSD", Side: "BUY", Amount: 1,
		Status: "CLOSED", CreatedAt: time.Now().UnixNano(),
	}}

	page, err := orders.List(context.Background(), userID, OrderFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 1 {
		t.Errorf("page has %d items, want the deleted account's history kept", len(page.Items))
	}
}

// TestListWhenTradingIsDown: the binding read succeeded, so the failure is another
// service's, and the caller hears it as one.
func TestListWhenTradingIsDown(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.fail = errors.New("pq: connection refused")

	_, err := orders.List(context.Background(), userID, OrderFilter{})
	if !is(err, ErrTradingDown) {
		t.Errorf("List with the view unreachable = %v, want ErrTradingDown", err)
	}
	// The cause stays wrapped: the handler answers a code, and the log is what has
	// to say which database failed how.
	if !strings.Contains(err.Error(), "pq:") {
		t.Errorf("error %q lost the database's reason, which is what the log needs", err)
	}
}

func TestListWhenBindingsAreDown(t *testing.T) {
	orders, bindings, _, _ := newOrderService()
	bindings.fail = errors.New("pool: exhausted")

	if _, err := orders.List(context.Background(), uuid.New(), OrderFilter{}); err == nil {
		t.Error("List with its own database down succeeded, want an error")
	}
}

// TestTradingErrKeepsACanceledRequestCanceled: a client that hung up is not an
// outage, and blaming fxts_trading for it would send someone to check a database.
func TestTradingErrKeepsACanceledRequestCanceled(t *testing.T) {
	userID, accountID := uuid.New(), uuid.New()
	orders, bindings, trading, _ := newOrderService()
	bindings.add(accountID, userID, "Main", time.Now())
	trading.fail = context.DeadlineExceeded

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := orders.List(ctx, userID, OrderFilter{})
	if is(err, ErrTradingDown) {
		t.Errorf("a canceled request was reported as an outage: %v", err)
	}
	if !is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the cancellation unchanged", err)
	}
}
