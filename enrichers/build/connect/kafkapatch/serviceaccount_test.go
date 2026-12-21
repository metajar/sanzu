// Service accounts are not part of this build (../patches/serviceaccount). Like
// the other tests here these need the patched module.
package kafkapatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const noServiceAccounts = "service accounts are not part of this build"

func TestCloudServiceAccountSASLFails(t *testing.T) {
	b := service.NewStreamBuilder()
	err := b.SetYAML(`
input:
  kafka_franz:
    seed_brokers: ["127.0.0.1:1"]
    topics: [t]
    consumer_group: g
    sasl:
      - mechanism: REDPANDA_CLOUD_SERVICE_ACCOUNT
output:
  drop: {}
`)
	if err == nil {
		var s *service.Stream
		if s, err = b.Build(); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err = s.Run(ctx)
		}
	}
	if err == nil || !strings.Contains(err.Error(), noServiceAccounts) {
		t.Fatalf("want an error with %q, got %v", noServiceAccounts, err)
	}
}

// Without authentication the call for a service account is the normal path: its
// error means "use a plain HTTP client".
func TestSchemaRegistryWithoutAuth(t *testing.T) {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Authorization header on %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		switch r.URL.Path {
		case "/subjects":
			_, _ = w.Write([]byte(`["flows-value"]`))
		case "/subjects/flows-value/versions":
			_, _ = w.Write([]byte(`[1]`))
		case "/subjects/flows-value/versions/1":
			_, _ = w.Write([]byte(`{"subject":"flows-value","version":1,"id":7,"schema":"\"string\""}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer registry.Close()

	b := service.NewStreamBuilder()
	if err := b.AddInputYAML("schema_registry:\n  url: " + registry.URL + "\n"); err != nil {
		t.Fatal(err)
	}
	var got []string
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		body, err := m.AsBytes()
		got = append(got, string(body))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !strings.Contains(got[0], `"subject":"flows-value"`) {
		t.Fatalf("want the one schema of the registry, got %q", got)
	}
}
