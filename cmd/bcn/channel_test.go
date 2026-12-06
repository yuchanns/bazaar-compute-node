package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestLoginPage(t *testing.T) {
	page, finish, closePage, err := serveLogin(loginInfo{Agent: "kana", Channel: "telegram:0", Message: "Scan it", QRCode: []byte("png-bytes")})
	if err != nil {
		t.Fatal(err)
	}
	defer closePage()
	get := func(path string) string {
		t.Helper()
		res, err := http.Get(strings.TrimSuffix(page, "/") + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return string(body)
	}
	if html := get("/"); !strings.Contains(html, "kana · telegram:0") || !strings.Contains(html, "Scan it") || !strings.Contains(html, `src="/qrcode.png"`) {
		t.Fatalf("page = %s", html)
	}
	if png := get("/qrcode.png"); png != "png-bytes" {
		t.Fatalf("qrcode = %q", png)
	}
	finish("Logged in as Bot.")
	if got := get("/status"); got != "Logged in as Bot." {
		t.Fatalf("status = %q", got)
	}
}
