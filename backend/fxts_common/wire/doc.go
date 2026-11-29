// Package wire is the message contract this family of services shares: the
// Command Envelope and its payloads, the quote batches on fx.quotes, and the
// status events on fx.trades.
//
// It is the only place a field name, a command type, a source, an error code or a
// topic name is spelled. Two services that disagree about one of those are two
// services where one answers a command the other never believes it sent, and the
// disagreement shows up as a position that exists in one process's view of the book
// and not in the other's (docs/adr/fxts_common/0004).
//
// docs/fxts_common/MESSAGES.md in this module is the human-readable version of this package and
// the source of truth for the wire; this package is what enforces it. A service
// reads and writes through here rather than redefining a field, inventing a code, or
// naming a topic of its own.
//
// What this package knows is the shape of a message and what makes one valid. What
// it does not know is what a message means to do: the trading engine, the stop-out
// rule and the streams all live above it.
package wire
