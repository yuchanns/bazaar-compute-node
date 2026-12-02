{{if .Targets}}Pending inbox targets: {{len .Targets}}.{{range .Targets}}
[target={{.Target}} pending={{.Pending}} latest-msg={{.LatestMsg}}]{{end}}{{else}}No pending inbox targets.{{end}}
