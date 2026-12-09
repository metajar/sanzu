package main

// new writes enrichers/<name>/ from enrichers/template, replacing the marked
// sections with the requested key and output fields.

import (
	"errors"
	"fmt"
	"go/format"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

var identRe = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

// reservedDirs are directories of enrichers/ that are not enrichers.
var reservedDirs = []string{"sdk", "build", "cmd", "template", "remote"}

type field struct{ name, typ string }

func goName(s string) string {
	var b strings.Builder
	for _, part := range strings.Split(s, "_") {
		switch part {
		case "id", "ip", "url", "as", "asn", "vlan":
			b.WriteString(strings.ToUpper(part))
		default:
			b.WriteString(strings.ToUpper(part[:1]) + part[1:])
		}
	}
	return b.String()
}

func parseFields(spec, def string, types []string) ([]field, error) {
	var out []field
	seen := map[string]bool{}
	for _, item := range strings.Split(spec, ",") {
		name, typ, _ := strings.Cut(strings.TrimSpace(item), ":")
		if typ == "" {
			typ = def
		}
		if !identRe.MatchString(name) || seen[goName(name)] {
			return nil, fmt.Errorf("field %q must be a unique lower_snake name", name)
		}
		if !slices.Contains(types, typ) {
			return nil, fmt.Errorf("field %s: type %q is not one of %s", name, typ, strings.Join(types, ", "))
		}
		seen[goName(name)] = true
		out = append(out, field{name, typ})
	}
	return out, nil
}

var sectionRe = regexp.MustCompile(`(?s)// sanzu:begin (\w+)\n.*?// sanzu:end \w+\n`)

func replaceSections(src string, with map[string]string) (string, error) {
	done := map[string]bool{}
	out := sectionRe.ReplaceAllStringFunc(src, func(m string) string {
		name := sectionRe.FindStringSubmatch(m)[1]
		done[name] = true
		return with[name]
	})
	for name := range with {
		if !done[name] {
			return "", fmt.Errorf("the template lacks the section %q", name)
		}
	}
	return out, nil
}

var goTypes = map[string]string{"ip": "sdk.IP", "string": "string", "highcard": "string", "uint64": "uint64", "int64": "int64", "float64": "float64", "bool": "bool", "[]string": "[]string"}

// sample values of an output, as Go literals for the object and the expectation.
var samples = map[string][2]string{
	"string": {`"core"`, `"core"`}, "highcard": {`"core"`, `"core"`}, "uint64": {`100`, `uint64(100)`},
	"int64": {`-5`, `int64(-5)`}, "float64": {`1.5`, `1.5`}, "bool": {`true`, `true`},
	"[]string": {`[]string{"a", "b"}`, `[]string{"a", "b"}`},
}

func sections(name string, keys, outs []field) (code, test map[string]string) {
	var k, bind, out, api, conv strings.Builder
	for _, f := range keys {
		fmt.Fprintf(&k, "%s %s `sanzu:\"%s\"`\n", goName(f.name), goTypes[f.typ], f.name)
		fmt.Fprintf(&bind, "%q: %q,\n", f.name, f.name)
	}
	var object, expect strings.Builder
	for _, f := range outs {
		opt := ""
		if f.typ == "highcard" {
			opt = ",highcard"
		}
		fmt.Fprintf(&out, "%s %s `sanzu:\"%s%s\"`\n", goName(f.name), goTypes[f.typ], f.name, opt)
		fmt.Fprintf(&api, "%s %s `json:\"%s\"`\n", goName(f.name), goTypes[f.typ], f.name)
		fmt.Fprintf(&conv, "%s: o.%s,\n", goName(f.name), goName(f.name))
		fmt.Fprintf(&object, "%q: %s,\n", f.name, samples[f.typ][0])
		fmt.Fprintf(&expect, "%q: %s,\n", f.name, samples[f.typ][1])
	}
	code = map[string]string{
		"doc": "// Package " + packageName(name) + " is the " + name + " enricher. Its API is\n//\n//	GET <url>/objects?<key field>=<value>  ->  {\"results\":[{...}]}\n//\n",
		"key": "// Key is what one lookup is keyed by.\ntype Key struct {\n" + k.String() + "}\n\n" +
			"// bindingKey maps each Key field to the row column it is read from.\nvar bindingKey = map[string]string{\n" + bind.String() + "}\n",
		"out": "// Out is what the enricher writes: one column per field, named <prefix><field>.\ntype Out struct {\n" + out.String() + "}\n\n" +
			"// apiObject is one object as the API returns it.\ntype apiObject struct {\n" + api.String() + "}\n\n" +
			"// toOut is the only conversion from the API, so that Lookup and any List you add\n// cannot disagree.\nfunc toOut(o apiObject) Out {\nreturn Out{\n" + conv.String() + "}\n}\n",
	}
	var fx strings.Builder
	fx.WriteString("// One key per behaviour of the API double, and the object it holds.\nvar (\n")
	for i, v := range []string{"foundKey", "emptyKey", "ambiguousKey", "notFoundKey", "forbiddenKey", "brokenKey", "slowKey"} {
		var values []string
		for _, f := range keys {
			value := fmt.Sprintf("%q", fmt.Sprintf("key%d", i+1))
			switch f.typ {
			case "ip":
				value = fmt.Sprintf(`"192.0.2.%d"`, i+1)
			case "uint64":
				value = fmt.Sprint(i + 1)
			}
			values = append(values, fmt.Sprintf("%q: %s", f.name, value))
		}
		fmt.Fprintf(&fx, "%s = map[string]any{%s}\n", v, strings.Join(values, ", "))
	}
	fx.WriteString("\nobject = map[string]any{\n" + object.String() + "}\nwant = map[string]any{\n" + expect.String() + "}\n)\n")
	return code, map[string]string{"fixtures": fx.String()}
}

func packageName(name string) string {
	p := strings.ReplaceAll(name, "_", "")
	if token.IsKeyword(p) || p == "sdk" || p == "main" {
		p += "enricher"
	}
	return p
}

func instantiate(src, name string, with map[string]string) ([]byte, error) {
	src, err := replaceSections(src, with)
	if err != nil {
		return nil, err
	}
	src = strings.Replace(src, "\npackage template\n", "\npackage "+packageName(name)+"\n", 1)
	if rest, ok := strings.CutPrefix(src, "package template\n"); ok {
		src = "package " + packageName(name) + "\n" + rest
	}
	src = strings.Replace(src, `const Name = "template"`, fmt.Sprintf("const Name = %q", name), 1)
	src = strings.ReplaceAll(src, "SANZU_ENRICH_TEMPLATE_", "SANZU_ENRICH_"+strings.ToUpper(name)+"_")
	return format.Source([]byte(src))
}

func (a *app) scaffold(args []string) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return errors.New("usage: new <name> --keys f:type,... --outputs f[:type],...")
	}
	name := args[0]
	fs := a.flags("new")
	keySpec := fs.String("keys", "", "")
	outSpec := fs.String("outputs", "", "")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if a.root == "" {
		return errors.New("not in the repository (use --root)")
	}
	if !identRe.MatchString(name) || slices.Contains(reservedDirs, name) || slices.Contains([]string{"exporter", "interface", "geoip", "prefix", "sampling"}, name) {
		return fmt.Errorf("%q is not a usable enricher name (lower_snake, not reserved)", name)
	}
	keys, err := parseFields(*keySpec, "", []string{"ip", "string", "uint64"})
	if err != nil {
		return fmt.Errorf("--keys: %w", err)
	}
	outs, err := parseFields(*outSpec, "string", []string{"string", "highcard", "uint64", "int64", "float64", "bool", "[]string"})
	if err != nil {
		return fmt.Errorf("--outputs: %w", err)
	}
	dir := filepath.Join(a.root, "enrichers", name)
	if _, err := os.Stat(dir); err == nil {
		return fmt.Errorf("%s already exists", dir)
	}
	code, test := sections(name, keys, outs)
	files := map[string][]byte{}
	for from, to := range map[string]string{"template.go": name + ".go", "template_test.go": name + "_test.go"} {
		src, err := os.ReadFile(filepath.Join(a.root, "enrichers", "template", from))
		if err != nil {
			return err
		}
		with := code
		if from == "template_test.go" {
			with = test
		}
		if files[to], err = instantiate(string(src), name, with); err != nil {
			return fmt.Errorf("%s: %w", from, err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for n, data := range files {
		if err := os.WriteFile(filepath.Join(dir, n), data, 0o644); err != nil {
			return err
		}
		fmt.Fprintln(a.out, "wrote", filepath.Join("enrichers", name, n))
	}
	fmt.Fprintf(a.out, "next: edit it, then\n  (cd enrichers && go test ./%s && go run ./cmd/sanzu-enrich gen)\n", name)
	return nil
}
