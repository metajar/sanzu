package remote

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// maxKeys bounds one lookup request.
const maxKeys = 10_000

// Serve runs a Go source as a remote enricher service on addr, so that the same
// code can be "a simple binary" outside Connect. If the source also implements
// sdk.Lister, /list is served too. It returns only on a server error.
func Serve[K comparable, O any](addr string, source sdk.Looker[K, O]) error {
	return serve[K, O](addr, source)
}

// ServeLister is Serve for a source that can only be listed.
func ServeLister[K comparable, O any](addr string, source sdk.Lister[K, O]) error {
	return serve[K, O](addr, source)
}

func serve[K comparable, O any](addr string, source any) error {
	h, err := Handler[K, O](source)
	if err != nil {
		return err
	}
	s := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	return s.ListenAndServe()
}

// Handler serves the remote protocol for source, which implements sdk.Looker,
// sdk.Lister or both. Wrap it to add authentication or TLS. (A PrefixLister
// cannot be served: the protocol has no prefix form.)
func Handler[K comparable, O any](source any) (http.Handler, error) {
	codec, err := sdk.NewCodec[K, O]()
	if err != nil {
		return nil, err
	}
	looker, canLook := source.(sdk.Looker[K, O])
	lister, canList := source.(sdk.Lister[K, O])
	if !canLook && !canList {
		return nil, fmt.Errorf("remote: %T implements neither Looker nor Lister for these types", source)
	}

	lookupOne := func(r *http.Request, raw map[string]any) (res lookupResult) {
		defer func() {
			if p := recover(); p != nil {
				log.Printf("remote: Lookup panicked: %v", p)
				res = lookupResult{Error: "lookup failed"}
			}
		}()
		k, err := codec.DecodeKey(raw)
		if err != nil {
			return lookupResult{Error: "bad key: " + err.Error()}
		}
		found := false
		o, err := looker.Lookup(r.Context(), k)
		switch {
		case errors.Is(err, sdk.ErrNotFound):
			return lookupResult{Found: &found}
		case errors.Is(err, sdk.ErrAmbiguous):
			return lookupResult{Error: AmbiguousError}
		case err == nil:
			var values map[string]any
			if values, err = codec.EncodeOut(o); err == nil {
				found = true
				return lookupResult{Found: &found, Values: values}
			}
		}
		// The detail stays here: it may name credentials or internal hosts.
		log.Printf("remote: Lookup: %v", err)
		return lookupResult{Error: "lookup failed"}
	}

	mux := http.NewServeMux()
	if canLook {
		mux.HandleFunc("POST /lookup", func(w http.ResponseWriter, r *http.Request) {
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
			dec.UseNumber()
			var req lookupRequest
			if err := dec.Decode(&req); err != nil || len(req.Keys) > maxKeys {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			resp := lookupResponse{Results: make([]lookupResult, len(req.Keys))}
			for i, k := range req.Keys {
				resp.Results[i] = lookupOne(r, k)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		})
	}
	if canList {
		mux.HandleFunc("GET /list", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			buf := bufio.NewWriterSize(w, 1<<16)
			enc := json.NewEncoder(buf)
			n := 0
			var writeErr error
			err := func() (err error) {
				defer func() {
					if p := recover(); p != nil {
						err = fmt.Errorf("List panicked: %v", p)
					}
				}()
				return lister.List(r.Context(), func(k K, o O) {
					key, ok := codec.EncodeKey(k)
					if !ok || writeErr != nil {
						return
					}
					values, err := codec.EncodeOut(o)
					if err != nil {
						writeErr = err
						return
					}
					writeErr = enc.Encode(listLine{Key: key, Values: values})
					n++
				})
			}()
			if err == nil {
				err = writeErr
			}
			if err == nil {
				err = r.Context().Err()
			}
			if err != nil {
				log.Printf("remote: List: %v", err)
				if n == 0 {
					http.Error(w, "list failed", http.StatusInternalServerError)
					return
				}
				// Part of the list is out: drop the connection so that the
				// client cannot take it for complete.
				panic(http.ErrAbortHandler)
			}
			_ = buf.Flush()
		})
	}
	return mux, nil
}
