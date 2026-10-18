package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	loggingtype "google.golang.org/genproto/googleapis/logging/type"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testEntry(logName, id, payload string, ts time.Time, sev loggingtype.LogSeverity) *loggingpb.LogEntry {
	return &loggingpb.LogEntry{
		LogName:   logName,
		InsertId:  id,
		Timestamp: timestamppb.New(ts),
		Severity:  sev,
		Payload:   &loggingpb.LogEntry_TextPayload{TextPayload: payload},
	}
}

func jsonLines(t *testing.T, stdout string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("line is not JSON: %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestListEntriesHappyPath(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("default order is newest first", func(t *testing.T) {
		fake, endpoint := startFake(t)
		fake.SetEntries(
			testEntry("projects/p1/logs/app", "id-1", "first", base, loggingtype.LogSeverity_INFO),
			testEntry("projects/p1/logs/app", "id-2", "second", base.Add(time.Second), loggingtype.LogSeverity_ERROR),
			testEntry("projects/p1/logs/app", "id-3", "third", base.Add(2*time.Second), loggingtype.LogSeverity_WARNING),
		)

		res := runGrapple(t, endpoint, "--project=p1")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}

		lines := jsonLines(t, res.stdout)
		if len(lines) != 3 {
			t.Fatalf("got %d entries, want 3", len(lines))
		}
		if got := lines[0]["insertId"]; got != "id-3" {
			t.Errorf("first insertId = %v, want id-3", got)
		}
		if got := lines[0]["textPayload"]; got != "third" {
			t.Errorf("first textPayload = %v, want third", got)
		}
		if got := lines[0]["severity"]; got != "WARNING" {
			t.Errorf("first severity = %v, want WARNING", got)
		}

		reqs := fake.Requests()
		if len(reqs) != 1 {
			t.Fatalf("got %d requests, want 1", len(reqs))
		}
		if got := reqs[0].GetResourceNames(); len(got) != 1 || got[0] != "projects/p1" {
			t.Errorf("resource names = %v, want [projects/p1]", got)
		}
		if filter := reqs[0].GetFilter(); !strings.HasPrefix(filter, `timestamp >= "`) {
			t.Errorf("default filter = %q, want a timestamp lower bound", filter)
		}
	})

	t.Run("endpoint as a flag", func(t *testing.T) {
		fake, endpoint := startFake(t)
		fake.SetEntries(testEntry("projects/p1/logs/app", "id-1", "only", base, loggingtype.LogSeverity_INFO))

		res := runGrapple(t, "", "--project=p1", "--endpoint="+endpoint)
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		if got := len(jsonLines(t, res.stdout)); got != 1 {
			t.Fatalf("got %d entries, want 1", got)
		}
	})

	t.Run("json payload is preserved", func(t *testing.T) {
		fake, endpoint := startFake(t)
		payload, err := structpb.NewStruct(map[string]any{"user": "alice", "attempt": 3})
		if err != nil {
			t.Fatalf("building payload: %v", err)
		}
		fake.SetEntries(&loggingpb.LogEntry{
			LogName:   "projects/p1/logs/app",
			InsertId:  "id-json",
			Timestamp: timestamppb.New(base),
			Payload:   &loggingpb.LogEntry_JsonPayload{JsonPayload: payload},
		})

		res := runGrapple(t, endpoint, "--project=p1")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		lines := jsonLines(t, res.stdout)
		if len(lines) != 1 {
			t.Fatalf("got %d entries, want 1", len(lines))
		}
		got, ok := lines[0]["jsonPayload"].(map[string]any)
		if !ok {
			t.Fatalf("jsonPayload = %T, want an object", lines[0]["jsonPayload"])
		}
		if got["user"] != "alice" || got["attempt"] != float64(3) {
			t.Errorf("jsonPayload = %v, want user=alice attempt=3", got)
		}
	})

	t.Run("empty result set", func(t *testing.T) {
		_, endpoint := startFake(t)
		res := runGrapple(t, endpoint, "--project=p1")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		if strings.TrimSpace(res.stdout) != "" {
			t.Errorf("stdout = %q, want empty", res.stdout)
		}
	})
}

func TestListEntriesPagination(t *testing.T) {
	fake, endpoint := startFake(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	entries := make([]*loggingpb.LogEntry, 1200)
	for i := range entries {
		entries[i] = testEntry("projects/p1/logs/bulk", fmt.Sprintf("id-%04d", i), fmt.Sprintf("msg %d", i), base.Add(time.Duration(i)*time.Second), loggingtype.LogSeverity_INFO)
	}
	fake.SetEntries(entries...)

	res := runGrapple(t, endpoint, "--project=p1")
	if res.exitCode != 0 {
		t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
	}
	lines := jsonLines(t, res.stdout)
	if len(lines) != 1200 {
		t.Fatalf("got %d entries, want 1200", len(lines))
	}
	if first, last := lines[0]["insertId"], lines[1199]["insertId"]; first != "id-1199" || last != "id-0000" {
		t.Errorf("page boundaries = [%v ... %v], want [id-1199 ... id-0000]", first, last)
	}

	reqs := fake.Requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if reqs[0].GetPageToken() != "" || reqs[0].GetPageSize() != 1000 {
		t.Errorf("first page token=%q size=%d, want \"\" and 1000", reqs[0].GetPageToken(), reqs[0].GetPageSize())
	}
	if reqs[1].GetPageToken() != "1000" {
		t.Errorf("second page token = %q, want 1000", reqs[1].GetPageToken())
	}
}

func TestListEntriesFilterWrapping(t *testing.T) {
	seed := func(t *testing.T) (*fakeLogging, string) {
		fake, endpoint := startFake(t)
		fake.SetEntries(testEntry("projects/p1/logs/app", "id-1", "boom", time.Now(), loggingtype.LogSeverity_ERROR))
		return fake, endpoint
	}

	t.Run("from and to", func(t *testing.T) {
		fake, endpoint := seed(t)
		res := runGrapple(t, endpoint, "--project=p1",
			"--from=2026-01-01T00:00:00Z", "--to=2026-01-01T01:00:00Z", "severity>=ERROR")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		reqs := fake.Requests()
		if len(reqs) != 1 {
			t.Fatalf("got %d requests, want 1", len(reqs))
		}
		want := `(severity>=ERROR) AND timestamp >= "2026-01-01T00:00:00Z" AND timestamp <= "2026-01-01T01:00:00Z"`
		if got := reqs[0].GetFilter(); got != want {
			t.Errorf("filter = %q, want %q", got, want)
		}
	})

	t.Run("freshness", func(t *testing.T) {
		fake, endpoint := seed(t)
		res := runGrapple(t, endpoint, "--project=p1", "--freshness=1h", "severity>=ERROR")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		reqs := fake.Requests()
		if len(reqs) != 1 {
			t.Fatalf("got %d requests, want 1", len(reqs))
		}
		filter := reqs[0].GetFilter()
		if !strings.HasPrefix(filter, `(severity>=ERROR) AND timestamp >= "`) {
			t.Errorf("filter = %q, want the wrapped user filter with a lower bound", filter)
		}
		if !strings.Contains(filter, `" AND timestamp <= "`) {
			t.Errorf("filter = %q, missing the upper bound", filter)
		}
	})
}

func TestListEntriesOrder(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seed := func(t *testing.T) (*fakeLogging, string) {
		fake, endpoint := startFake(t)
		fake.SetEntries(
			testEntry("projects/p1/logs/app", "older", "older", base, loggingtype.LogSeverity_INFO),
			testEntry("projects/p1/logs/app", "newer", "newer", base.Add(time.Hour), loggingtype.LogSeverity_INFO),
		)
		return fake, endpoint
	}

	t.Run("asc", func(t *testing.T) {
		fake, endpoint := seed(t)
		res := runGrapple(t, endpoint, "--project=p1", "--order=asc")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		if got := fake.Requests()[0].GetOrderBy(); got != "" {
			t.Errorf("order_by = %q, want empty", got)
		}
		lines := jsonLines(t, res.stdout)
		if lines[0]["insertId"] != "older" || lines[1]["insertId"] != "newer" {
			t.Errorf("asc order = [%v %v], want [older newer]", lines[0]["insertId"], lines[1]["insertId"])
		}
	})

	t.Run("desc", func(t *testing.T) {
		fake, endpoint := seed(t)
		res := runGrapple(t, endpoint, "--project=p1", "--order=desc")
		if res.exitCode != 0 {
			t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
		}
		if got := fake.Requests()[0].GetOrderBy(); got != "timestamp desc" {
			t.Errorf("order_by = %q, want \"timestamp desc\"", got)
		}
		lines := jsonLines(t, res.stdout)
		if lines[0]["insertId"] != "newer" || lines[1]["insertId"] != "older" {
			t.Errorf("desc order = [%v %v], want [newer older]", lines[0]["insertId"], lines[1]["insertId"])
		}
	})
}

func TestListEntriesRateLimitRetry(t *testing.T) {
	fake, endpoint := startFake(t)
	fake.SetEntries(testEntry("projects/p1/logs/app", "id-1", "ok", time.Now(), loggingtype.LogSeverity_INFO))

	limited := status.New(codes.ResourceExhausted, "quota exceeded")
	limited, err := limited.WithDetails(&errdetails.ErrorInfo{
		Reason:   "RATE_LIMIT_EXCEEDED",
		Metadata: map[string]string{"quota_limit": "ReadGroup", "quota_limit_value": "100"},
	})
	if err != nil {
		t.Fatalf("attaching error details: %v", err)
	}
	fake.EnqueueError(limited.Err())

	res := runGrapple(t, endpoint, "--project=p1")
	if res.exitCode != 0 {
		t.Fatalf("exit = %d, stderr: %s", res.exitCode, res.stderr)
	}
	if got := len(jsonLines(t, res.stdout)); got != 1 {
		t.Fatalf("got %d entries, want 1", got)
	}
	if reqs := fake.Requests(); len(reqs) != 2 {
		t.Fatalf("got %d RPC attempts, want 2", len(reqs))
	}
	if !strings.Contains(res.stderr, "Rate limit exceeded (ReadGroup: 100), sleeping...") {
		t.Errorf("stderr missing the rate-limit message:\n%s", res.stderr)
	}
	if !strings.Contains(res.stderr, "Rate limit expired") {
		t.Errorf("stderr missing the recovery message:\n%s", res.stderr)
	}
}

func TestListEntriesErrorMapping(t *testing.T) {
	t.Run("unauthenticated", func(t *testing.T) {
		fake, endpoint := startFake(t)
		fake.EnqueueError(status.Error(codes.Unauthenticated, "nope"))

		res := runGrapple(t, endpoint, "--project=p1")
		if res.exitCode == 0 {
			t.Fatalf("exit = 0, want failure; stderr: %s", res.stderr)
		}
		if !strings.Contains(res.stderr, "authentication is disabled for a custom endpoint.") {
			t.Errorf("stderr = %q", res.stderr)
		}
	})

	t.Run("permission denied", func(t *testing.T) {
		fake, endpoint := startFake(t)
		fake.EnqueueError(status.Error(codes.PermissionDenied, "nope"))

		res := runGrapple(t, endpoint, "--project=p1")
		if res.exitCode == 0 {
			t.Fatalf("exit = 0, want failure; stderr: %s", res.stderr)
		}
		if !strings.Contains(res.stderr, `permission denied for project "p1"`) {
			t.Errorf("stderr = %q", res.stderr)
		}
	})
}

func TestConfigPrecedence(t *testing.T) {
	fake, endpoint := startFake(t)
	fake.SetEntries(testEntry("projects/any/logs/app", "id-1", "ok", time.Now(), loggingtype.LogSeverity_INFO))

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".grapple.yaml"), []byte("project: cfg-project\n"), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}

	res := runGrappleIn(t, dir, endpoint)
	if res.exitCode != 0 {
		t.Fatalf("config-only run: exit = %d, stderr: %s", res.exitCode, res.stderr)
	}
	res = runGrappleIn(t, dir, endpoint, "--project=cli-project")
	if res.exitCode != 0 {
		t.Fatalf("flag-override run: exit = %d, stderr: %s", res.exitCode, res.stderr)
	}

	reqs := fake.Requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if got := reqs[0].GetResourceNames(); len(got) != 1 || got[0] != "projects/cfg-project" {
		t.Errorf("config run resource names = %v, want [projects/cfg-project]", got)
	}
	if got := reqs[1].GetResourceNames(); len(got) != 1 || got[0] != "projects/cli-project" {
		t.Errorf("flag run resource names = %v, want [projects/cli-project]", got)
	}
}

func TestInvalidInvocation(t *testing.T) {
	t.Run("missing project", func(t *testing.T) {
		_, endpoint := startFake(t)
		res := runGrapple(t, endpoint)
		if res.exitCode == 0 {
			t.Fatal("exit = 0, want failure")
		}
		if !strings.Contains(res.stderr, `required flag "project" not set`) {
			t.Errorf("stderr = %q", res.stderr)
		}
	})

	t.Run("invalid order", func(t *testing.T) {
		_, endpoint := startFake(t)
		res := runGrapple(t, endpoint, "--project=p1", "--order=bogus")
		if res.exitCode == 0 {
			t.Fatal("exit = 0, want failure")
		}
		if !strings.Contains(res.stderr, `invalid --order "bogus"`) {
			t.Errorf("stderr = %q", res.stderr)
		}
	})
}
