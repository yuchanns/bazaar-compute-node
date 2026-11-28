package main

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/charmbracelet/colorprofile"
	"golang.org/x/term"
)

type uiTone int

const (
	toneDefault uiTone = iota
	toneBrand
	toneMuted
	toneOK
	toneActive
	toneWarn
	toneDanger
)

type kvRow struct {
	Key   string
	Value string
	Tone  uiTone
}

// cliUI provides consistent, TTY-aware terminal rendering built on lipgloss v2.
// On interactive terminals it emits styled tables, status badges, and left-accent cards.
// On non-TTY outputs (pipes, scripts, tests, NO_COLOR) it strips all ANSI sequences via
// colorprofile.NoTTY while keeping Unicode/CJK-accurate column alignment.
type cliUI struct {
	writer *colorprofile.Writer
	styled bool

	brandStyle   lipgloss.Style
	titleStyle   lipgloss.Style
	labelStyle   lipgloss.Style
	mutedStyle   lipgloss.Style
	okStyle      lipgloss.Style
	activeStyle  lipgloss.Style
	warnStyle    lipgloss.Style
	dangerStyle  lipgloss.Style
	headerStyle  lipgloss.Style
	borderStyle  lipgloss.Style
	cardBoxStyle lipgloss.Style
}

func newCLIUI(env CLIEnv, out io.Writer) *cliUI {
	noColor := strings.TrimSpace(os.Getenv("NO_COLOR")) != ""
	var styled bool
	var w *colorprofile.Writer

	if noColor {
		styled = false
		w = &colorprofile.Writer{Forward: out, Profile: colorprofile.NoTTY}
	} else if f, ok := out.(*os.File); ok {
		// For real OS streams, base styling on stdout/stderr TTY rather than stdin so pipes stay clean.
		if term.IsTerminal(int(f.Fd())) {
			w = colorprofile.NewWriter(out, os.Environ())
			styled = w.Profile != colorprofile.NoTTY && w.Profile != colorprofile.ASCII
		} else {
			styled = false
			w = &colorprofile.Writer{Forward: out, Profile: colorprofile.NoTTY}
		}
	} else {
		// In tests with bytes.Buffer, honor injected env.IsTTY deterministically.
		styled = env.IsTTY != nil && env.IsTTY()
		if styled {
			w = &colorprofile.Writer{Forward: out, Profile: colorprofile.TrueColor}
		} else {
			w = &colorprofile.Writer{Forward: out, Profile: colorprofile.NoTTY}
		}
	}

	accent := lipgloss.Color("#38BDF8")
	muted := lipgloss.Color("#64748B")
	okColor := lipgloss.Color("#10B981")
	activeColor := lipgloss.Color("#06B6D4")
	warnColor := lipgloss.Color("#F59E0B")
	dangerColor := lipgloss.Color("#EF4444")

	return &cliUI{
		writer:       w,
		styled:       styled,
		brandStyle:   lipgloss.NewStyle().Foreground(accent).Bold(true),
		titleStyle:   lipgloss.NewStyle().Bold(true),
		labelStyle:   lipgloss.NewStyle().Foreground(muted),
		mutedStyle:   lipgloss.NewStyle().Foreground(muted),
		okStyle:      lipgloss.NewStyle().Foreground(okColor).Bold(true),
		activeStyle:  lipgloss.NewStyle().Foreground(activeColor).Bold(true),
		warnStyle:    lipgloss.NewStyle().Foreground(warnColor).Bold(true),
		dangerStyle:  lipgloss.NewStyle().Foreground(dangerColor).Bold(true),
		headerStyle:  lipgloss.NewStyle().Foreground(accent).Bold(true),
		borderStyle:  lipgloss.NewStyle().Foreground(muted),
		cardBoxStyle: lipgloss.NewStyle().Border(lipgloss.ThickBorder(), false, false, false, true).BorderForeground(accent).PaddingLeft(1),
	}
}

func (u *cliUI) println(s string) {
	_, _ = fmt.Fprintln(u.writer, s)
}

func (u *cliUI) printf(format string, args ...any) {
	_, _ = fmt.Fprintf(u.writer, format, args...)
}

func (u *cliUI) styleFor(t uiTone) lipgloss.Style {
	switch t {
	case toneBrand:
		return u.brandStyle
	case toneMuted:
		return u.mutedStyle
	case toneOK:
		return u.okStyle
	case toneActive:
		return u.activeStyle
	case toneWarn:
		return u.warnStyle
	case toneDanger:
		return u.dangerStyle
	default:
		return lipgloss.NewStyle()
	}
}

func (u *cliUI) paint(text string, tone uiTone) string {
	if !u.styled || tone == toneDefault {
		return text
	}
	return u.styleFor(tone).Render(text)
}

func (u *cliUI) toneForStatus(status string) uiTone {
	s := strings.ToLower(strings.TrimSpace(status))
	switch {
	case s == "" || s == "-" || s == "offline" || s == "stopped" || s == "disabled" || s == "no" || s == "unknown":
		return toneMuted
	case s == "running" || s == "ready" || s == "enabled" || s == "true" || s == "yes" || s == "up_to_date" || s == "approved" || s == "available":
		return toneOK
	case s == "working" || s == "update_available":
		return toneActive
	case strings.Contains(s, "stale") || strings.Contains(s, "pending") || s == "reconnecting" || s == "degraded" || s == "suspended" || s == "not-ready":
		return toneWarn
	case strings.Contains(s, "error") || s == "banned" || s == "unhealthy" || s == "unreachable" || s == "false" || s == "denied" || s == "rejected" || s == "incompatible" || s == "unavailable":
		return toneDanger
	default:
		return toneDefault
	}
}

// renderTable builds a CJK/Unicode-aligned table using lipgloss/table.
// On TTY it renders rounded borders and semantic colors; on non-TTY it emits clean
// header-underlined plain text with zero ANSI escapes.
func (u *cliUI) renderTable(headers []string, rows [][]string, cellTone func(row, col int, value string) uiTone) string {
	t := table.New().
		Headers(headers...).
		Rows(rows...).
		Wrap(false)

	if u.styled {
		t.Border(lipgloss.RoundedBorder()).
			BorderStyle(u.borderStyle).
			BorderHeader(true).
			BorderColumn(true).
			StyleFunc(func(row, col int) lipgloss.Style {
				base := lipgloss.NewStyle().Padding(0, 1)
				if row == table.HeaderRow {
					return u.headerStyle.Padding(0, 1)
				}
				if cellTone != nil && row >= 0 && row < len(rows) && col >= 0 && col < len(rows[row]) {
					if tone := cellTone(row, col, rows[row][col]); tone != toneDefault {
						return u.styleFor(tone).Padding(0, 1)
					}
				}
				return base
			})
	} else {
		plainBorder := lipgloss.Border{
			Bottom: "-",
			Middle: " ",
		}
		t.Border(plainBorder).
			BorderTop(false).
			BorderBottom(false).
			BorderLeft(false).
			BorderRight(false).
			BorderColumn(false).
			BorderHeader(true).
			StyleFunc(func(row, col int) lipgloss.Style {
				return lipgloss.NewStyle().PaddingRight(2)
			})
	}
	return t.Render()
}

// renderCard renders a sleek left-accent card (no right border so hashes, URLs, and paths copy cleanly).
func (u *cliUI) renderCard(title, badge string, badgeTone uiTone, rows []kvRow, extra ...string) string {
	var b strings.Builder

	header := title
	if u.styled {
		header = u.titleStyle.Render(title)
	}
	if badge != "" {
		badgeText := "[" + badge + "]"
		if u.styled {
			badgeText = u.paint(badgeText, badgeTone)
		}
		header += "  " + badgeText
	}
	b.WriteString(header)

	maxKeyWidth := 0
	for _, r := range rows {
		if w := lipgloss.Width(r.Key); w > maxKeyWidth {
			maxKeyWidth = w
		}
	}

	for _, r := range rows {
		b.WriteByte('\n')
		label := r.Key + ":"
		pad := strings.Repeat(" ", max(1, maxKeyWidth-lipgloss.Width(r.Key)+2))
		val := u.paint(r.Value, r.Tone)
		if u.styled {
			b.WriteString("  " + u.labelStyle.Render(label) + pad + val)
		} else {
			b.WriteString("  " + label + pad + val)
		}
	}

	for _, block := range extra {
		if strings.TrimSpace(block) == "" {
			continue
		}
		b.WriteString("\n\n")
		b.WriteString(strings.TrimRight(block, "\n"))
	}

	content := b.String()
	if !u.styled {
		return content
	}
	box := u.cardBoxStyle
	if badgeTone != toneDefault {
		switch badgeTone {
		case toneOK:
			box = box.BorderForeground(lipgloss.Color("#10B981"))
		case toneWarn:
			box = box.BorderForeground(lipgloss.Color("#F59E0B"))
		case toneDanger:
			box = box.BorderForeground(lipgloss.Color("#EF4444"))
		case toneActive:
			box = box.BorderForeground(lipgloss.Color("#06B6D4"))
		}
	}
	return box.Render(content)
}

func formatDurationHuman(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		m := int(d.Minutes())
		s := int(d.Seconds()) % 60
		return fmt.Sprintf("%dm %ds", m, s)
	}
	if d < 24*time.Hour {
		h := int(d.Hours())
		m := int(d.Minutes()) % 60
		return fmt.Sprintf("%dh %dm", h, m)
	}
	days := int(d.Hours()) / 24
	h := int(d.Hours()) % 24
	return fmt.Sprintf("%dd %dh", days, h)
}

func toneForRemainingPercent(pct float64) uiTone {
	switch {
	case pct >= 50:
		return toneOK
	case pct >= 20:
		return toneWarn
	default:
		return toneDanger
	}
}
