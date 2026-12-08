package template

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

// sanzu:begin fixtures

// One key per behaviour of the API double, and the object it holds.
var (
	foundKey     = map[string]any{"exporter_address": "192.0.2.1"}
	emptyKey     = map[string]any{"exporter_address": "192.0.2.2"} // 200, no results
	ambiguousKey = map[string]any{"exporter_address": "192.0.2.3"} // 200, two results
	notFoundKey  = map[string]any{"exporter_address": "192.0.2.4"} // 404
	forbiddenKey = map[string]any{"exporter_address": "192.0.2.5"} // 403
	brokenKey    = map[string]any{"exporter_address": "192.0.2.6"} // 500
	slowKey      = map[string]any{"exporter_address": "192.0.2.7"} // never answers

	object = map[string]any{"team": "core"} // as the API returns it
	want   = map[string]any{"team": "core"} // as it must reach the columns
)

// sanzu:end fixtures

func query(key map[string]any) string {
	q := url.Values{}
	for f, v := range key {
		q.Set(f, fmt.Sprint(v))
	}
	return q.Encode()
}

// double is the API as this enricher sees it, failures included.
func double(t *testing.T) *httptest.Server {
	reply := func(w http.ResponseWriter, objects ...map[string]any) {
		_ = json.NewEncoder(w).Encode(map[string]any{"results": append([]map[string]any{}, objects...)})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/objects" || r.Header.Get("Authorization") != "Token test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.RawQuery {
		case query(foundKey):
			reply(w, object)
		case query(ambiguousKey):
			reply(w, object, object)
		case query(notFoundKey):
			http.NotFound(w, r)
		case query(forbiddenKey):
			http.Error(w, "forbidden", http.StatusForbidden)
		case query(brokenKey):
			http.Error(w, "boom", http.StatusInternalServerError)
		case query(slowKey):
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		default:
			reply(w)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestConformance(t *testing.T) {
	sdktest.Conformance(t, Name, sdktest.Fixtures{
		Config:      map[string]any{"url": double(t).URL},
		Env:         map[string]string{"SANZU_ENRICH_TEMPLATE_TOKEN": "test-token"},
		Found:       []sdktest.Case{{Key: foundKey, Want: want}},
		NotFound:    []map[string]any{emptyKey},
		Ambiguous:   []map[string]any{ambiguousKey},
		Unavailable: []map[string]any{notFoundKey, forbiddenKey, brokenKey, slowKey},
		Timeout:     2 * time.Second,
	})
}
