Upgrade started: {{.Distribution}} {{.UpgradeVersion}} replaces {{.InstalledVersion}}.
The node exits now so whatever hosts it starts it again on the new release, which ends this session.{{if .ReminderID}} Reminder #{{.ReminderID}} wakes you afterwards.{{else}} No follow-up reminder could be scheduled, so nothing will wake you.{{end}} Confirm with `bcc node version`, then tell the user.
