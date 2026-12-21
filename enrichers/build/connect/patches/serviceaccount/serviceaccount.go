// Written by the Sanzu project, from the call sites only, without reading the
// upstream file it replaces (apply.sh puts it into the patched copy of Redpanda
// Connect). It removes a feature, service accounts, and unlocks none.

// Package serviceaccount answers the two calls that Connect's Apache-2.0
// components make for a Redpanda Cloud service account: there is none.
package serviceaccount

import (
	"errors"
	"net/http"

	"golang.org/x/oauth2"
)

var errNotBuilt = errors.New("service accounts are not part of this build")

// GetTokenSource always returns an error.
func GetTokenSource() (oauth2.TokenSource, error) { return nil, errNotBuilt }

// GetHTTPClient always returns an error.
func GetHTTPClient() (*http.Client, error) { return nil, errNotBuilt }
