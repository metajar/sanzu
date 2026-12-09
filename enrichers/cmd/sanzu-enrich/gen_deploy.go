package main

// The deployment files that follow from the enrichers: the variables Docker
// Compose passes to Connect, and one block per enricher in the Helm values.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

const (
	composeEnv = "deploy/docker/connect-enrichers.yaml"
	helmValues = "deploy/helm/sanzu/values.yaml"
)

// composeFile lists every variable of deploy/enrichers.env but the snapshot
// directory (connect.yaml gives that one a default of its own).
func composeFile(infos []sdk.Info) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# %s\n", header)
	b.WriteString("# connect.yaml extends this. A variable with no value is passed to the container only when it is\n# set in the shell or .env; unset leaves the connect/enrichers/*.yaml default.\nservices:\n  enricher-env:\n    environment:\n")
	for _, in := range infos {
		if in.Type == "" {
			fmt.Fprintf(&b, "      %s:\n", envName(in.Name, "enabled"))
		}
		for _, c := range in.Config {
			fmt.Fprintf(&b, "      %s:\n", c.Env)
		}
	}
	return b.Bytes()
}

var valuesKeyRe = regexp.MustCompile(`^  ([a-z][a-z0-9_]*):`)

// valuesFile adds a disabled block for each enricher that has none under the
// top-level `enrichers:` key of the chart's values. Existing blocks, comments
// and everything else are kept as they are; a removed enricher's block is left
// for a person to delete.
func valuesFile(old []byte, infos []sdk.Info) ([]byte, error) {
	lines := strings.SplitAfter(string(old), "\n")
	start := -1
	for i, l := range lines {
		if strings.TrimRight(l, " \r\n") == "enrichers:" {
			start = i
			break
		}
	}
	if start < 0 {
		return nil, errors.New("no top-level `enrichers:` key")
	}
	have := map[string]bool{}
	last := start // last line of the block that is not blank
	for i := start + 1; i < len(lines); i++ {
		l := lines[i]
		if strings.TrimSpace(l) == "" {
			continue
		}
		if l[0] != ' ' {
			break
		}
		last = i
		if m := valuesKeyRe.FindStringSubmatch(l); m != nil {
			have[m[1]] = true
		}
	}
	var add strings.Builder
	for _, in := range infos {
		if have[in.Name] {
			continue
		}
		var config, secrets []string
		for _, c := range in.Config {
			if c.Secret {
				secrets = append(secrets, c.Name)
			} else {
				config = append(config, c.Name)
			}
		}
		fmt.Fprintf(&add, "  # %s (added by `sanzu-enrich gen`)\n  %s:\n    enabled: false\n", firstLine(in.Doc), in.Name)
		add.WriteString(commented("    config: {}", config, "keys: "))
		add.WriteString(commented("    secretRef: {}", secrets, "Secret per key: {name: s, key: k} of "))
		add.WriteString("    settings: {}\n")
	}
	if add.Len() == 0 {
		return old, nil
	}
	out := strings.Join(lines[:last+1], "") + add.String() + strings.Join(lines[last+1:], "")
	return []byte(out), nil
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	return s
}

func commented(line string, names []string, what string) string {
	if len(names) == 0 {
		return line + "\n"
	}
	return fmt.Sprintf("%-18s# %s%s\n", line, what, strings.Join(names, ", "))
}

// deployFiles brings the Compose variables and the Helm values up to date.
func (g *generator) deployFiles(infos []sdk.Info) error {
	if err := g.emit(composeEnv, composeFile(infos)); err != nil {
		return err
	}
	old, err := os.ReadFile(filepath.Join(g.root, helmValues))
	if err != nil {
		return err
	}
	values, err := valuesFile(old, infos)
	if err != nil {
		return fmt.Errorf("%s: %w", helmValues, err)
	}
	return g.emit(helmValues, values)
}
