package sdk

// Placeholder implementations so the frozen api.go compiles while units run in
// parallel. Unit U1 (ef-sdk) deletes this file and implements them.

import "errors"

var errStub = errors.New("sdk: not implemented yet (U1)")

func register[C any, K comparable, O any](d Def[C, K, O]) {}
func parseIP(s string) (IP, error)                        { return IP{}, errStub }
func newRuntime(opts RuntimeOptions) (Runtime, error)     { return nil, errStub }
func allColumns() []Column                                { return nil }
func registered() []string                                { return nil }

// DefaultSettings are the SDK defaults (design section 5). U1 fills them in.
var DefaultSettings = Settings{}

func normIfName(s string) string    { return s }
func normShortHost(s string) string { return s }
func normLower(s string) string     { return s }
