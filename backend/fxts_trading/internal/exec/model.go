package exec

import "fxts_trading/internal/broker"

type unit struct {
	item Item
	job  *job
}

// job tracks the messages delivered together. Commit fires once every message in
// the job has been resolved — committed, refused, or dead-lettered.
type job struct {
	b    broker.Job
	left int32
}
