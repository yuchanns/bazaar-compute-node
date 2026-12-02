package hostio

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/andreburgaud/crypt2go/padding"
)

func TestStreamingCBCAndMalformedTail(t *testing.T) {
	key := []byte("01234567890123456789012345678901")
	block, _ := aes.NewCipher(key)
	for _, size := range []int{0, 1, 16, 31, 32, 32768, 65539} {
		plain := bytes.Repeat([]byte("x"), size)
		padded, _ := padding.NewPkcs7Padding(32).Pad(plain)
		encrypted := make([]byte, len(padded))
		cipher.NewCBCEncrypter(block, key[:16]).CryptBlocks(encrypted, padded)
		reader, err := downloadReader(io.NopCloser(bytes.NewReader(encrypted)), table{"algorithm": "aes-cbc", "key": string(key), "iv": string(key[:16]), "padding_block_size": int64(32)})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("size %d: got %d bytes, %v", size, len(got), err)
		}
	}
	for _, encrypted := range [][]byte{{1}, make([]byte, 32)} {
		var out bytes.Buffer
		if err := decryptStream(&out, bytes.NewReader(encrypted), cipher.NewCBCDecrypter(block, key[:16]), 32); err == nil {
			t.Fatal("accepted malformed ciphertext")
		}
	}
}

func TestResponseMetadataAndRedirectPolicy(t *testing.T) {
	name, media := attachmentMetadata(table{"name": "image", "kind": "image"}, http.Header{"Content-Type": {"image/jpeg"}})
	if name != "image.jpg" || media != "image/jpeg" {
		t.Fatalf("JPEG: %s %s", name, media)
	}
	name, _ = attachmentMetadata(table{"name": "document"}, http.Header{"Content-Type": {"application/zip"}})
	if name != "document.zip" {
		t.Fatalf("ZIP: %s", name)
	}
	name, _ = attachmentMetadata(table{"name": "event.pdf"}, http.Header{"Content-Disposition": {`attachment; filename="response.txt"`}})
	if name != "event.pdf" {
		t.Fatalf("explicit name: %s", name)
	}
	var reached bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/target" {
			reached = true
			return
		}
		http.Redirect(w, r, "/target", http.StatusFound)
	}))
	defer server.Close()
	owner := &ownerClient{http: server.Client()}
	response, err := requestClient(owner, table{"follow_redirects": false}).Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 302 || reached {
		t.Fatal("redirect policy was ignored")
	}
	if owner.http.CheckRedirect != nil {
		t.Fatal("per-request redirect policy changed the shared client")
	}
}

func TestFileTailAndSQLiteSelect(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "transcript.jsonl")
	if err := os.WriteFile(file, []byte("prefix\nlast\n"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readFile(file, file, dir, table{"tail": true, "max_bytes": int64(5), "no_follow": true})
	if err != nil || string(got) != "last\n" {
		t.Fatalf("tail: %q %v", got, err)
	}
	if runtime.GOOS != "windows" {
		link := filepath.Join(dir, "link")
		if err := os.Symlink(file, link); err != nil {
			t.Fatal(err)
		}
		if _, err := readFile(file, link, dir, table{"no_follow": true}); err == nil {
			t.Fatal("symlink accepted")
		}
	}
	db, err := sql.Open("sqlite", filepath.Join(dir, "steps.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE steps (idx INTEGER, step_type INTEGER, step_payload TEXT); INSERT INTO steps VALUES (1, 17, 'old'), (2, 17, 'quota exceeded'), (3, 4, 'done')`); err != nil {
		t.Fatal(err)
	}
	rows, err := selectSQLite(t.Context(), db, table{"table": "steps", "columns": table{int64(1): "step_type", int64(2): "step_payload"}, "where": table{int64(1): table{int64(1): "idx", int64(2): ">", int64(3): int64(1)}, int64(2): table{int64(1): "step_type", int64(2): "=", int64(3): int64(17)}}, "order_by": "idx", "descending": true, "limit": int64(1), "text_limits": table{"step_payload": int64(5)}})
	if err != nil {
		t.Fatal(err)
	}
	result := rows[0].([]any)
	if len(result) != 1 || result[0].(map[string]any)["step_payload"] != "quota" {
		t.Fatalf("SQLite selection: %v", rows)
	}
	if runtime.GOOS != "windows" {
		t.Setenv("HOME", dir)
		path, err := within("/workspace", "~/steps.db")
		if err != nil || !strings.HasPrefix(path, dir) {
			t.Fatalf("home path: %s %v", path, err)
		}
	}
}

func TestInspectionStampRejectsChangedFileAndOtherOwner(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(file)
	s := new(service)
	s.inspected.Store(int64(1), inspectedFile{owner: 7, info: info, path: file})
	if _, err := s.stamped(caller{source: 8}, 1); err == nil {
		t.Fatal("accepted another owner's stamp")
	}
	if err := os.WriteFile(file, []byte("after changed size"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.stamped(caller{source: 7}, 1); err == nil {
		t.Fatal("accepted changed file")
	}
}
