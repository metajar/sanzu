package main

import (
	"embed"
	"regexp"
	"slices"
	"strings"
)

// The licence texts the tool knows, as sequences of words. "<*>" stands for a
// name or a short variation (at most slotWords words).
//
//go:embed templates/*.txt
var templateFS embed.FS

const slotWords = 25

// Connect's licenses/rcl.md, known so that an exception can name it. Never allowed.
const rcl = "LicenseRef-Redpanda-Community-License"

type template struct {
	licence string
	parts   [][]string // literal word runs, separated by a slot
}

// Order matters only for the appendix, which holds the short notice of
// Apache-2.0 and must be taken out before that.
var templateFiles = []struct{ file, licence string }{
	{"apache-2.0.txt", "Apache-2.0"},
	{"apache-2.0-appendix.txt", ""},
	{"apache-2.0-notice.txt", "Apache-2.0"},
	{"mpl-2.0.txt", "MPL-2.0"},
	{"bsd-3-clause.txt", "BSD-3-Clause"},
	{"bsd-3-clause-author.txt", "BSD-3-Clause"},
	{"bsd-2-clause.txt", "BSD-2-Clause"},
	{"mit.txt", "MIT"},
	{"isc.txt", "ISC"},
	{"rcl.txt", rcl},
}

var templates = func() []template {
	var ts []template
	for _, f := range templateFiles {
		b, err := templateFS.ReadFile("templates/" + f.file)
		if err != nil {
			panic(err)
		}
		t := template{licence: f.licence}
		for part := range strings.SplitSeq(string(b), "<*>") {
			if w := words(part); len(w) > 0 {
				t.parts = append(t.parts, w)
			}
		}
		ts = append(ts, t)
	}
	return ts
}()

// Licences that are recognised by name and never allowed. They are looked for
// in what is left after the known texts are taken out (the MPL names the GPL).
var forbidden = []struct{ licence, phrase string }{
	{"AGPL", "affero general public license"},
	{"LGPL", "lesser general public license"},
	{"LGPL", "library general public license"},
	{"GPL", "gnu general public license"},
	{"SSPL", "server side public license"},
	{"BUSL", "business source license"},
	{rcl, "redpanda community license"},
	{"Commons-Clause", "commons clause"},
	{"CC", "creative commons"},
	{"EPL", "eclipse public license"},
	{"BSL-1.0", "boost software license"},
}

// Words that only occur where terms are granted or restricted: text with one of
// them that is no known licence is a text nobody recognises.
var termWords = []string{"permission", "permitted", "redistribution", "redistribute", "sublicense",
	"warranty", "warranties", "shall", "prohibited", "royalty"}

var lineMarker = regexp.MustCompile(`(?m)^[ \t]*(?://|#|>)?[ \t]*(?:\(?[0-9]{1,2}[.)]|\(?[a-z]\)|[*•-])?[ \t]+`)

// "(a)", "a.": a list marker inside a line, where another copy of a text has a break.
var inlineMarker = regexp.MustCompile(`\((?:[a-z0-9]|i{2,3}|iv)\)|\s[a-c]\.\s`)
var nonWord = regexp.MustCompile(`[^a-z0-9]+`)

// words reduces a text to what a licence says: lower case, no punctuation, no
// numbers (list and section numbers differ between copies), no list markers, one
// spelling of "license".
func words(s string) []string {
	s = strings.ToLower(strings.ReplaceAll(s, "\r", ""))
	s = lineMarker.ReplaceAllString(s, " ")
	s = inlineMarker.ReplaceAllString(s, " ")
	s = strings.NewReplacer("https:", "http:", "licence", "license").Replace(s)
	w := strings.Fields(nonWord.ReplaceAllString(s, " "))
	return slices.DeleteFunc(w, func(w string) bool { return strings.Trim(w, "0123456789") == "" })
}

// find returns the first span of text that is this template, or (-1, -1).
func (t template) find(text []string) (int, int) {
	for start := 0; ; start++ {
		i := index(text[start:], t.parts[0], len(text))
		if i < 0 {
			return -1, -1
		}
		start += i
		end, ok := start+len(t.parts[0]), true
		for _, p := range t.parts[1:] {
			j := index(text[end:], p, slotWords)
			if j < 0 {
				ok = false
				break
			}
			end += j + len(p)
		}
		if ok {
			return start, end
		}
	}
}

// index finds run in text, starting no later than at word max.
func index(text, run []string, max int) int {
	for i := 0; i <= max && i+len(run) <= len(text); i++ {
		if slices.Equal(text[i:i+len(run)], run) {
			return i
		}
	}
	return -1
}

// recognise returns the licences in a text, and whether terms are left that are
// none of them.
func recognise(s string) (found []string, unknown bool) {
	text := words(s)
	for _, t := range templates {
		for {
			a, b := t.find(text)
			if a < 0 {
				break
			}
			if t.licence != "" {
				found = append(found, t.licence)
			}
			// A separator no template contains, so that two halves do not join into a text.
			text = slices.Concat(text[:a], []string{"|"}, text[b:])
		}
	}
	rest := " " + strings.Join(text, " ") + " "
	for _, f := range forbidden {
		if strings.Contains(rest, " "+f.phrase+" ") {
			found = append(found, f.licence)
			// "lesser general public license" must not count as the GPL too.
			rest = strings.ReplaceAll(rest, " "+f.phrase+" ", " | ")
		}
	}
	for _, w := range termWords {
		if strings.Contains(rest, " "+w+" ") {
			unknown = true
		}
	}
	slices.Sort(found)
	return slices.Compact(found), unknown
}
