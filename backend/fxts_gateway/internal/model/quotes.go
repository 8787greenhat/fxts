package model

// QuoteList is the body of GET /quotes: what this instance has recently seen for each
// symbol, in one answer. Its entries are the same objects the quote stream sends as
// its opening snapshot frame, and the same window decides which of them appear,
// because the two endpoints answer one question about one buffer
// (`docs/adr/fxts_gateway/0018`).
//
// The field is `items`, as every list this service answers with is, not `quotes` as
// the frame spells it: one shape for a body, another for a frame.
//
// There is no cursor and no history — the buffer holds nothing older than the
// freshness window (`docs/adr/fxts_gateway/0008`). A symbol with no price inside that window
// is absent rather than answered at its last known value, which is what lets a caller
// tell an outage from a market that has not moved.
type QuoteList struct {
	Items []SnapshotEntry `json:"items"`
}
