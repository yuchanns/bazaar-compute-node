[inbox notice:
Inbox update: {{.TotalUnreadCount}} unread {{if eq .TotalUnreadCount 1}}message{{else}}messages{{end}} total; {{len .Rows}} changed {{if eq (len .Rows) 1}}target{{else}}targets{{end}}{{range .Rows}}
{{.Target}}  pending: {{.PendingCount}} {{if eq .PendingCount 1}}message{{else}}messages{{end}} · first msg={{.FirstID}}{{if .HasLatestSender}} · latest sender @{{.LatestSender}}{{end}} · latest msg={{.LatestID}}{{range .Flags}} · {{if eq . "mention"}}you were mentioned{{else}}{{.}}{{end}}{{end}}{{end}}{{range .Notices}}
{{.}}{{end}}{{if .ClosingBracketOnOwnLine}}
{{end}}]