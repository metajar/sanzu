//go:build race

package sinkout

// raceDetector: the tests run under -race (about 20x slower here); the adapter property test then runs
// its short seed count, so the package stays inside go test's 10 min default timeout.
const raceDetector = true
