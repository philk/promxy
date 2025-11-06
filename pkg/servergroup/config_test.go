package servergroup

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/common/version"
	"gopkg.in/yaml.v2"
)

func TestDefaultUserAgent(t *testing.T) {
	// Test that the default user agent is set correctly
	expectedUserAgent := fmt.Sprintf("Promxy/%s", version.Version)
	if defaultUserAgent != expectedUserAgent {
		t.Errorf("defaultUserAgent = %q, want %q", defaultUserAgent, expectedUserAgent)
	}
}

func TestDefaultConfigUserAgent(t *testing.T) {
	// Test that DefaultConfig has the user agent set
	expectedUserAgent := fmt.Sprintf("Promxy/%s", version.Version)
	if DefaultConfig.HTTPConfig.UserAgent != expectedUserAgent {
		t.Errorf("DefaultConfig.HTTPConfig.UserAgent = %q, want %q", DefaultConfig.HTTPConfig.UserAgent, expectedUserAgent)
	}
}

func TestUserAgentYAMLUnmarshal(t *testing.T) {
	tests := []struct {
		name              string
		yaml              string
		expectedUserAgent string
	}{
		{
			name: "custom user agent",
			yaml: `
http_client:
  user_agent: "CustomAgent/1.0"
`,
			expectedUserAgent: "CustomAgent/1.0",
		},
		{
			name: "no user agent specified, uses default",
			yaml: `
http_client:
  dial_timeout: 200ms
`,
			expectedUserAgent: fmt.Sprintf("Promxy/%s", version.Version),
		},
		{
			name: "empty config uses default",
			yaml: `
scheme: http
`,
			expectedUserAgent: fmt.Sprintf("Promxy/%s", version.Version),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var cfg Config
			err := yaml.Unmarshal([]byte(tt.yaml), &cfg)
			if err != nil {
				t.Fatalf("Failed to unmarshal YAML: %v", err)
			}

			if cfg.HTTPConfig.UserAgent != tt.expectedUserAgent {
				t.Errorf("UserAgent = %q, want %q", cfg.HTTPConfig.UserAgent, tt.expectedUserAgent)
			}
		})
	}
}

func TestUserAgentYAMLMarshal(t *testing.T) {
	cfg := DefaultConfig
	cfg.HTTPConfig.UserAgent = "TestAgent/2.0"

	data, err := yaml.Marshal(&cfg)
	if err != nil {
		t.Fatalf("Failed to marshal config: %v", err)
	}

	// Check that user_agent is present in the YAML
	yamlStr := string(data)
	if !strings.Contains(yamlStr, "user_agent: TestAgent/2.0") {
		t.Errorf("Marshaled YAML does not contain user_agent field.\nGot:\n%s", yamlStr)
	}
}

func TestUserAgentAppliedToHTTPClient(t *testing.T) {
	// Create a test server that captures the User-Agent header
	var capturedUserAgent string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedUserAgent = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	// Create a servergroup with a custom user agent
	sg, err := NewServerGroup()
	if err != nil {
		t.Fatalf("Failed to create ServerGroup: %v", err)
	}
	defer sg.Cancel()

	cfg := DefaultConfig
	cfg.HTTPConfig.UserAgent = "TestPromxy/1.2.3"

	err = sg.ApplyConfig(&cfg)
	if err != nil {
		t.Fatalf("Failed to apply config: %v", err)
	}

	// Make a request using the servergroup's client
	req, err := http.NewRequest("GET", ts.URL, nil)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}

	resp, err := sg.client.Do(req)
	if err != nil {
		t.Fatalf("Failed to make request: %v", err)
	}
	defer resp.Body.Close()

	// Verify the User-Agent header was set correctly
	if capturedUserAgent != "TestPromxy/1.2.3" {
		t.Errorf("User-Agent header = %q, want %q", capturedUserAgent, "TestPromxy/1.2.3")
	}
}

func TestDefaultUserAgentAppliedToHTTPClient(t *testing.T) {
	// Create a test server that captures the User-Agent header
	var capturedUserAgent string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedUserAgent = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	// Create a servergroup with default config
	sg, err := NewServerGroup()
	if err != nil {
		t.Fatalf("Failed to create ServerGroup: %v", err)
	}
	defer sg.Cancel()

	err = sg.ApplyConfig(&DefaultConfig)
	if err != nil {
		t.Fatalf("Failed to apply config: %v", err)
	}

	// Make a request using the servergroup's client
	req, err := http.NewRequest("GET", ts.URL, nil)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}

	resp, err := sg.client.Do(req)
	if err != nil {
		t.Fatalf("Failed to make request: %v", err)
	}
	defer resp.Body.Close()

	// Verify the User-Agent header was set to the default
	expectedUserAgent := fmt.Sprintf("Promxy/%s", version.Version)
	if capturedUserAgent != expectedUserAgent {
		t.Errorf("User-Agent header = %q, want %q", capturedUserAgent, expectedUserAgent)
	}
}

func TestEmptyUserAgentNotApplied(t *testing.T) {
	// Create a test server that captures the User-Agent header
	var capturedUserAgent string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedUserAgent = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	// Create a servergroup with empty user agent
	sg, err := NewServerGroup()
	if err != nil {
		t.Fatalf("Failed to create ServerGroup: %v", err)
	}
	defer sg.Cancel()

	cfg := DefaultConfig
	cfg.HTTPConfig.UserAgent = "" // Explicitly set to empty

	err = sg.ApplyConfig(&cfg)
	if err != nil {
		t.Fatalf("Failed to apply config: %v", err)
	}

	// Make a request using the servergroup's client
	req, err := http.NewRequest("GET", ts.URL, nil)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}

	resp, err := sg.client.Do(req)
	if err != nil {
		t.Fatalf("Failed to make request: %v", err)
	}
	defer resp.Body.Close()

	// Verify the User-Agent header is the default Go user agent
	// (since we didn't wrap it with UserAgentRoundTripper)
	if !strings.HasPrefix(capturedUserAgent, "Go-http-client/") {
		t.Errorf("User-Agent header = %q, want Go-http-client/*", capturedUserAgent)
	}
}
