package httplog

import (
	"strings"
	"testing"
)

func TestRedactBodyHidesSecrets(t *testing.T) {
	for _, body := range []string{
		`{"username":"alice","password":"correct horse battery"}`,
		`{"current_password":"old password 1","new_password":"new password 2"}`,
		`{"refresh_token":"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.xyz"}`,
		`{"access_token":"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.xyz"}`,
	} {
		got := string(redactBody([]byte(body)))
		if strings.Contains(got, "correct horse battery") || strings.Contains(got, "old password") ||
			strings.Contains(got, "new password") || strings.Contains(got, "eyJ") {
			t.Errorf("redactBody(%s) = %s, want the secret replaced", body, got)
		}
		if !strings.Contains(got, `"***"`) {
			t.Errorf("redactBody(%s) = %s, want a *** placeholder", body, got)
		}
	}
}

func TestRedactBodyKeepsOtherFields(t *testing.T) {
	got := string(redactBody([]byte(`{"username":"alice","email":"a@b.com","password":"secret secret"}`)))
	if !strings.Contains(got, `"username":"alice"`) || !strings.Contains(got, `"email":"a@b.com"`) {
		t.Errorf("redactBody = %s, want username and email kept", got)
	}
}

func TestRedactBodyLeavesNonJSONObjectsAlone(t *testing.T) {
	for _, body := range []string{`username=alice`, `["a","b"]`, `not json at all`} {
		if got := string(redactBody([]byte(body))); got != body {
			t.Errorf("redactBody(%q) = %q, want unchanged", body, got)
		}
	}
}

func TestRedactBodyLeavesBodiesWithoutSecrets(t *testing.T) {
	body := `{"username":"alice","email":"a@b.com"}`
	if got := string(redactBody([]byte(body))); got != body {
		t.Errorf("redactBody(%q) = %q, want unchanged", body, got)
	}
}
