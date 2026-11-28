package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	runtimedebug "runtime/debug" // same alias main.go uses, so the test reads like it
	"strings"
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"

	"fxts_risk/internal/repo"
)

// The startup line is the only place this process says which build it is. Once a
// wrong image tag is running, every log line it produces looks identical to the
// right one, and a book stopped out on the wrong threshold reads like a market
// event rather than a deploy.
func TestBuildInfoNamesTheProgramTheCommitAndTheToolchain(t *testing.T) {
	info := &runtimedebug.BuildInfo{
		Path:      "fxts_risk/cmd/riskd",
		GoVersion: "go1.27.3",
		Main:      runtimedebug.Module{Path: "fxts_risk", Version: "v0.3.1"},
		Settings: []runtimedebug.BuildSetting{
			{Key: "vcs.revision", Value: "9419f86"},
			{Key: "vcs.modified", Value: "false"},
			// Everything else — build flags, every transitive dependency — is what
			// `go version -m` is for, not what a log line is for.
			{Key: "CGO_ENABLED", Value: "0"},
		},
	}

	got := fieldsLine(buildInfoFields(info))
	for _, want := range []string{"fxts_risk/cmd/riskd", "go1.27.3", "revision", "9419f86", "vcs_modified", "false", "v0.3.1"} {
		if !strings.Contains(got, want) {
			t.Errorf("the startup line does not say %q: %q", want, got)
		}
	}
	if strings.Contains(got, "CGO_ENABLED") {
		t.Errorf("build flags belong in the binary, not the log: %q", got)
	}
}

// A build from a working tree reports "(devel)" as its version. The revision and
// its dirty flag already carry that, so inventing a version nobody tagged would
// put a release label on an unreleased binary.
func TestAnUntaggedBuildNamesNoVersion(t *testing.T) {
	for _, version := range []string{"", "(devel)"} {
		info := &runtimedebug.BuildInfo{
			Path:      "fxts_risk/cmd/riskd",
			GoVersion: "go1.27.3",
			Main:      runtimedebug.Module{Path: "fxts_risk", Version: version},
			Settings:  []runtimedebug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}, {Key: "vcs.modified", Value: "true"}},
		}

		fields := buildInfoFields(info)
		if len(fields)%2 != 0 {
			t.Errorf("fields are not key,value pairs: %v", fields)
		}
		for _, f := range fields {
			if f == "" {
				t.Errorf("an empty field in the startup line: %v", fields)
			}
			if version != "" && f == version {
				t.Errorf("the untagged version %q reached the startup line: %v", version, fields)
			}
		}
	}
}

// Whatever the toolchain reports, the line this process writes at startup has to
// say which program it is and which Go built it: a container running the wrong
// image still answers /healthz, and this is the line that tells the two apart.
func TestTheStartupLineAlwaysNamesTheProgramAndToolchain(t *testing.T) {
	var buf bytes.Buffer
	// logger.L is a variable precisely so a test can point it somewhere readable;
	// the package's own logger writes to io.Discard under go test.
	original := logger.L
	logger.L = slog.New(slog.NewTextHandler(&buf, nil))
	t.Cleanup(func() { logger.L = original })

	logBuildInfo()

	line := strings.TrimSuffix(buf.String(), "\n")
	if !strings.Contains(line, `msg="riskd starting"`) && !strings.Contains(line, "msg=riskd starting") {
		t.Fatalf("not the startup line: %q", line)
	}
	if !strings.Contains(line, "module=fxts_risk/cmd/riskd") {
		t.Errorf("the line does not say which program this is: %q", line)
	}
	if !strings.Contains(line, "go_version=go1.") {
		t.Errorf("the line does not say which Go built it: %q", line)
	}
}

// The grant check and the snapshot have to agree about which views exist, or
// startup passes a gate that the first reconcile then fails: checking
// gateway_accounts while reading gateway_orders would report a ready process that
// cannot load the book. Reading the SQL rather than importing a name list is how
// that is caught here — repo has no exported view names on purpose, since the
// queries are the only thing allowed to know them.
func TestTheGateChecksEveryViewTheSnapshotReads(t *testing.T) {
	src := readRepoSQL(t)

	for _, v := range views {
		if !strings.Contains(src, "FROM "+v) {
			t.Errorf("the startup gate checks SELECT on %s, but no snapshot query reads it", v)
		}
	}
	for _, v := range []string{"gateway_accounts", "gateway_orders"} {
		if !contains(views, v) {
			t.Errorf("%s is read by the snapshot but not checked at startup", v)
		}
	}
	if len(views) != 2 {
		t.Errorf("this service is granted two views; views holds %d: %v", len(views), views)
	}
}

// fieldsLine renders the key,value pairs the way the log line does, so an
// assertion can read the startup line as text rather than as a slice of any.
func fieldsLine(fields []any) string {
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = fmt.Sprint(f)
	}
	return strings.Join(parts, " ")
}

func contains(haystack []string, needle string) bool {
	for _, v := range haystack {
		if v == needle {
			return true
		}
	}
	return false
}

// readRepoSQL returns the package's SQL as text, which is the only place the view
// names exist. Test files are excluded: a test naming a view must not make the
// gate correct.
func readRepoSQL(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("../../internal/repo/*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no repo sources to read: %v", err)
	}
	var all bytes.Buffer
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("reading %s: %v", f, err)
		}
		all.Write(b)
	}
	return all.String()
}

// A database that never answers must end with an error, not a hang: the retry loop
// waits pingWait between tries, and a shutdown signal arriving during those waits
// has to leave immediately rather than finish the sequence. That path is the one a
// `podman compose stop` exercises.
func TestPingDatabaseLeavesWhenTheContextEnds(t *testing.T) {
	db, err := repo.Open(context.Background(), "postgres://nobody@127.0.0.1:1/none?sslmode=disable", 1)
	if err != nil {
		t.Fatalf("Open of an unreachable URL: %v", err)
	}
	t.Cleanup(db.Close)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	started := time.Now()
	err = pingDatabase(ctx, db)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want context.Canceled", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("gave up after %s: a cancelled context should not wait out the retry sequence", elapsed)
	}
}
