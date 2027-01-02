package starlink

import (
	"embed"
	"io/fs"
)

//go:embed all:lua
var rawLuaFS embed.FS

var luaFS fs.FS

func init() {
	var err error
	luaFS, err = fs.Sub(rawLuaFS, "lua")
	if err != nil {
		panic(err)
	}
}
