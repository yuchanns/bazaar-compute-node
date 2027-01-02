package web

import (
	"embed"
	"io/fs"
)

//go:embed all:assets all:templates
var rawFS embed.FS

var (
	staticFS fs.FS
	iconsFS  fs.FS
	logosFS  fs.FS
	themesFS fs.FS
	tmplFS   fs.FS
)

func init() {
	var err error
	if staticFS, err = fs.Sub(rawFS, "assets/static"); err != nil {
		panic(err)
	}
	if iconsFS, err = fs.Sub(rawFS, "assets/icons"); err != nil {
		panic(err)
	}
	if logosFS, err = fs.Sub(rawFS, "assets/logos"); err != nil {
		panic(err)
	}
	if themesFS, err = fs.Sub(rawFS, "assets/themes"); err != nil {
		panic(err)
	}
	if tmplFS, err = fs.Sub(rawFS, "templates"); err != nil {
		panic(err)
	}
}
