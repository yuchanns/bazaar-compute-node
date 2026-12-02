package main

import (
	"fmt"
	"io"
	"os"

	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/charmbracelet/colorprofile"
)

// ui writes styled output on a terminal and plain text through pipes or NO_COLOR, with
// columns aligned by display width either way.
type ui struct {
	out *colorprofile.Writer
}

func newUI(w io.Writer) ui {
	if os.Getenv("NO_COLOR") != "" {
		return ui{&colorprofile.Writer{Forward: w, Profile: colorprofile.NoTTY}}
	}
	return ui{colorprofile.NewWriter(w, os.Environ())}
}

var (
	accent = lipgloss.Color("#38BDF8")
	muted  = lipgloss.Color("#64748B")
)

func (u ui) table(headers []string, rows [][]string) {
	t := table.New().
		Border(lipgloss.RoundedBorder()).
		BorderStyle(lipgloss.NewStyle().Foreground(muted)).
		Headers(headers...).
		Rows(rows...).
		StyleFunc(func(row, _ int) lipgloss.Style {
			if row == table.HeaderRow {
				return lipgloss.NewStyle().Foreground(accent).Bold(true).Padding(0, 1)
			}
			return lipgloss.NewStyle().Padding(0, 1)
		})
	fmt.Fprintln(u.out, t.Render())
}

func (u ui) println(text string) {
	fmt.Fprintln(u.out, text)
}
