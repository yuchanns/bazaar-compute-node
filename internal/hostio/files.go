package hostio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"uuid"
)

// readable resolves path against c's workspace, follows its links, and asks the grant.
func readable(c caller, path string) (string, error) {
	path, err := within(c.Workspace, path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return "", err
	}
	if c.grant != nil {
		if err := c.grant.Read(resolved); err != nil {
			return "", err
		}
	}
	return resolved, nil
}

// read(path) is the file's content.
func (s *service) read(c caller, session int32, args []any) {
	path := arg[string](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		resolved, err := readable(c, path)
		if err != nil {
			return nil, err
		}
		data, err := os.ReadFile(resolved)
		return []any{string(data)}, err
	})
}

// list(path) is the names in a directory, sorted.
func (s *service) list(c caller, session int32, args []any) {
	path := arg[string](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		resolved, err := readable(c, path)
		if err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(resolved)
		if err != nil {
			return nil, err
		}
		names := make([]any, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		return []any{names}, nil
	})
}

// stat(path) is {size, dir, modified_ms}.
func (s *service) stat(c caller, session int32, args []any) {
	path := arg[string](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		resolved, err := readable(c, path)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(resolved)
		if err != nil {
			return nil, err
		}
		return []any{map[string]any{"size": info.Size(), "dir": info.IsDir(), "modified_ms": info.ModTime().UnixMilli()}}, nil
	})
}

// download({url, headers, name, timeout_ms}) streams the response body into a new file
// under the workspace's .bcn/attachments, answering {path, size, sha256, content_type}.
func (s *service) download(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	url, name := field[string](opts, "url"), filepath.Base(field[string](opts, "name"))
	if name == "." || name == string(filepath.Separator) || name == "" {
		name = "attachment"
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header = header(opts)
		resp, err := hc.http.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return nil, fmt.Errorf("io: download answered %d", resp.StatusCode)
		}
		dir := filepath.Join(c.Workspace, ".bcn", "attachments", uuid.NewV7().String())
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		path := filepath.Join(dir, name)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		sum := sha256.New()
		size, err := io.Copy(io.MultiWriter(file, sum), resp.Body)
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			os.RemoveAll(dir)
			return nil, err
		}
		return []any{map[string]any{"path": path, "size": size, "sha256": hex.EncodeToString(sum.Sum(nil)),
			"content_type": resp.Header.Get("Content-Type")}}, nil
	})
}

// upload({path, url, method, headers, field, fields, name, timeout_ms}) sends a file:
// as a multipart form part named field with the other fields when field is given, as
// the raw body otherwise. It answers {status, headers, body}.
func (s *service) upload(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	method := field[string](opts, "method")
	if method == "" {
		method = http.MethodPost
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		resolved, err := readable(c, field[string](opts, "path"))
		if err != nil {
			return nil, err
		}
		file, err := os.Open(resolved)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		var (
			body        io.Reader = file
			contentType string
			pipeR       *io.PipeReader
			pipeW       *io.PipeWriter
			form        *multipart.Writer
		)
		part := field[string](opts, "field")
		if part != "" {
			pipeR, pipeW = io.Pipe()
			form = multipart.NewWriter(pipeW)
			contentType = form.FormDataContentType()
			body = pipeR
		}
		req, err := http.NewRequestWithContext(ctx, method, field[string](opts, "url"), body)
		if err != nil {
			if pipeR != nil {
				_ = pipeR.Close()
				_ = pipeW.Close()
			}
			return nil, err
		}
		req.Header = header(opts)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if pipeR != nil {
			done := make(chan struct{})
			go func() {
				defer close(done)
				pipeW.CloseWithError(writeForm(form, opts, part, file, resolved))
			}()
			defer func() {
				_ = pipeR.Close()
				<-done
			}()
		}
		resp, err := hc.http.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		var out bytes.Buffer
		if _, err := io.Copy(&out, resp.Body); err != nil {
			return nil, err
		}
		return []any{responseTable(resp, out.Bytes())}, nil
	})
}

func writeForm(form *multipart.Writer, opts table, part string, file io.Reader, path string) error {
	for _, kv := range pairs(opts, "fields") {
		if err := form.WriteField(kv[0], kv[1]); err != nil {
			return err
		}
	}
	name := field[string](opts, "name")
	if name == "" {
		name = filepath.Base(path)
	}
	w, err := form.CreateFormFile(part, name)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, file); err != nil {
		return err
	}
	return form.Close()
}
