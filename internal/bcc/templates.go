package bcc

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"text/template"
)

//go:embed templates/*.tpl
var templateFS embed.FS

var bccTemplates = mustParseTemplates()

func mustParseTemplates() *template.Template {
	root := template.New("").Option("missingkey=error")
	entries, err := fs.ReadDir(templateFS, "templates")
	if err != nil {
		panic(fmt.Errorf("bcc: read templates: %w", err))
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		raw, err := fs.ReadFile(templateFS, path.Join("templates", name))
		if err != nil {
			panic(fmt.Errorf("bcc: read template %s: %w", name, err))
		}
		// Normalize CRLF checkouts on Windows; strip the single trailing POSIX newline
		// on output templates (wrapper script templates keep their trailing newline).
		src := strings.ReplaceAll(string(raw), "\r\n", "\n")
		if !strings.HasPrefix(name, "bcc.") {
			src = strings.TrimSuffix(src, "\n")
		}
		if _, err := root.New(name).Parse(src); err != nil {
			panic(fmt.Errorf("bcc: parse template %s: %w", name, err))
		}
	}
	return root
}

func renderTemplate(name string, data any) string {
	var buf bytes.Buffer
	if err := bccTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		panic(fmt.Errorf("bcc: execute template %s: %w", name, err))
	}
	return buf.String()
}
