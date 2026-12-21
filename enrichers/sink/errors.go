package sink

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Class of a ClickHouse error.
type Class int

const (
	ClassTransient Class = iota
	ClassData
	ClassConfig
)

func (c Class) String() string {
	switch c {
	case ClassData:
		return "data"
	case ClassConfig:
		return "config"
	}
	return "transient"
}

// CHError is an error answered by ClickHouse (HTTP status and exception code).
type CHError struct {
	HTTP int
	Code int // 0 if unknown
	Text string
}

func (e *CHError) Error() string {
	if e.Code == 0 { // perhaps not from ClickHouse (a proxy's page): the start shows what answered
		return fmt.Sprintf("clickhouse: http %d without an exception code: %q", e.HTTP, truncate(e.Text, 200))
	}
	return fmt.Sprintf("clickhouse: http %d code %d: %s", e.HTTP, e.Code, e.Text)
}

// IdentityError: a ClickHouse replica's hostName() cannot be tied to exactly one system.clusters entry,
// so the sink cannot tell which replica answered (identity.go). An install problem (ClassConfig).
type IdentityError struct {
	HostName string // the replica's hostName()
	Detail   string
}

const identityErrorPrefix = "sink: replica identity: "

func (e *IdentityError) Error() string { return identityErrorPrefix + e.Detail }

var codeRE = regexp.MustCompile(`Code: (\d+)`)

// NewCHError builds a CHError, extracting the code from the body if needed.
func NewCHError(httpStatus, code int, text string) *CHError {
	if code == 0 {
		if m := codeRE.FindStringSubmatch(text); m != nil {
			code, _ = strconv.Atoi(m[1])
		}
	}
	return &CHError{HTTP: httpStatus, Code: code, Text: strings.TrimSpace(text)}
}

var dataCodes = map[int]bool{6: true, 16: true, 26: true, 27: true, 38: true, 41: true, 53: true, 69: true, 70: true, 72: true,
	117: true, 131: true, 321: true, 349: true, 441: true, 467: true, 469: true, 675: true, 676: true}

// 164 READONLY and 452 SETTING_CONSTRAINT_VIOLATION: the profile forbids a setting the sink pins on
// every INSERT (one block, so the token alone deduplicates): an install problem, never a bad row, even
// when ClickHouse answers it with HTTP 400.
var configCodes = map[int]bool{497: true, 170: true, 60: true, 81: true, 516: true, 192: true, 194: true, 164: true, 452: true}

// Classify sorts an error into data (bad row), config (install problem) and
// transient (everything else, including network errors).
func Classify(err error) Class {
	var ie *IdentityError
	if errors.As(err, &ie) {
		return ClassConfig
	}
	var ce *CHError
	if !errors.As(err, &ce) {
		return ClassTransient
	}
	if configCodes[ce.Code] {
		return ClassConfig
	}
	if ce.Code == 117 && strings.Contains(ce.Text, "Unknown field found while parsing") {
		return ClassTransient
	}
	// ClickHouse names its code, in the header or the body. A 400 without one is a proxy's or a load balancer's: no
	// proof that a row is bad, so nothing goes to the DLQ for it
	if ce.HTTP == 400 && ce.Code != 0 || dataCodes[ce.Code] {
		return ClassData
	}
	return ClassTransient
}
