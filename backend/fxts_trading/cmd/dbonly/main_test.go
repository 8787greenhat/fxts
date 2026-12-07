package main

import (
	"testing"
	"time"
)

func TestSustainableRequiresCommitsInWindow(t *testing.T) {
	good := sample{Planned: 1000, Submitted: 1000, Committed: 1000, CommittedInWindow: 990}
	if !good.sustainable() {
		t.Fatal("99% committed within the window should qualify")
	}
	late := good
	late.CommittedInWindow = 989
	if late.sustainable() {
		t.Fatal("late commits must not qualify the rate")
	}
	bad := good
	bad.Rejected = 1
	if bad.sustainable() {
		t.Fatal("a rejected order must invalidate the rate")
	}
}

func TestSplitWindowIntoStrictBatches(t *testing.T) {
	batch := nextBatch(0, 1000, 25000, 100, 5*time.Millisecond)
	if batch.count != 100 || batch.at != 3960*time.Microsecond {
		t.Fatalf("expected the first batch to hit the 100-item limit: %+v", batch)
	}
	batch = nextBatch(0, 1000, 1000, 100, 5*time.Millisecond)
	if batch.count != 6 || batch.at != 5*time.Millisecond {
		t.Fatalf("expected the first batch to flush at 5 ms: %+v", batch)
	}
}
