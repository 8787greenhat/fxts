package a2trace

import (
	"bytes"
	"encoding/csv"
	"strings"
	"testing"
	"time"
	"uuid"
)

func TestRecordsFirstTriggerPerOrder(t *testing.T) {
	var out bytes.Buffer
	trace, err := New(&out)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	trace.Record(Observation{id, time.Unix(0, 200), 100, "ASK", "91.863"})
	trace.Record(Observation{id, time.Unix(0, 300), 250, "BID", "91.8"})
	if err := trace.Flush(); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(strings.NewReader(out.String())).ReadAll()
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected header and one trigger: %s (%v)", out.String(), err)
	}
	if got := strings.Join(rows[1], ","); got != id.String()+",200,100,ASK,91.863" {
		t.Fatalf("incorrect first trigger: %s", got)
	}
}
