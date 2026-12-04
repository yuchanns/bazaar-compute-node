package hostio

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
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
			return "", coded(CodeGrantDenied, err)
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
		data, err := readFile(resolved, path, c.Workspace, arg[table](args, 1))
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

// stat(path[, opts]) is {size, dir, modified_ms, symlink}. When opts.no_follow is
// true, a final symbolic link is inspected with os.Lstat without following it, after
// confirming its resolved parent + name stays within the caller's read grant.
func (s *service) stat(c caller, session int32, args []any) {
	path := arg[string](args, 0)
	opts := arg[table](args, 1)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		if field[bool](opts, "no_follow") {
			out, err := statNoFollow(c, path)
			return []any{out}, err
		}
		resolved, err := readable(c, path)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(resolved)
		if err != nil {
			return nil, err
		}
		symlink := false
		if full, err := within(c.Workspace, path); err == nil {
			if linfo, err := os.Lstat(full); err == nil {
				symlink = linfo.Mode()&os.ModeSymlink != 0
			}
		}
		return []any{map[string]any{
			"size":        info.Size(),
			"dir":         info.IsDir(),
			"modified_ms": info.ModTime().UnixMilli(),
			"symlink":     symlink,
		}}, nil
	})
}

func statNoFollow(c caller, path string) (map[string]any, error) {
	full, err := within(c.Workspace, path)
	if err != nil {
		return nil, err
	}
	full, err = filepath.Abs(full)
	if err != nil {
		return nil, err
	}
	candidate := full
	if parent := filepath.Dir(full); parent != full {
		parentResolved, err := evalExistingPath(parent)
		if err != nil {
			return nil, err
		}
		candidate = filepath.Join(parentResolved, filepath.Base(full))
	}
	if c.grant != nil {
		if err := c.grant.Read(candidate); err != nil {
			return nil, coded(CodeGrantDenied, err)
		}
	}
	info, err := os.Lstat(candidate)
	if err != nil {
		return nil, err
	}
	symlink := info.Mode()&os.ModeSymlink != 0
	return map[string]any{
		"size":        info.Size(),
		"dir":         !symlink && info.IsDir(),
		"modified_ms": info.ModTime().UnixMilli(),
		"symlink":     symlink,
	}, nil
}

// evalExistingPath resolves symlinks through the deepest existing ancestor of p and
// rejoins any non-existent tail components so grant checks run before os.Lstat.
func evalExistingPath(p string) (string, error) {
	cur := filepath.Clean(p)
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			resolved, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			resolved, err = filepath.Abs(resolved)
			if err != nil {
				return "", err
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved, nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Abs(p)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// download({url, headers, attachment_id, name, media_type, timeout_ms, connect_timeout_ms,
// read_timeout_ms}) saves an inbound attachment to attachments/<attachment_id><suffix>
// in the workspace, written aside and moved into place once whole. It answers
// {relative_path, size_bytes, name, media_type}.
func (s *service) download(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	url := field[string](opts, "url")
	id, err := uuid.Parse(field[string](opts, "attachment_id"))
	if err != nil {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: attachment_id: %w", err))
		return
	}
	cfg, err := parsePhaseTimeouts(opts, true)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		reqCtx, guard, cancelPhase := s.withPhaseGuard(ctx, cfg)
		defer cancelPhase(nil)
		if guard != nil {
			defer guard.finish()
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
		if err != nil {
			return nil, coded(CodeInvalidArgument, err)
		}
		req.Header = header(opts)
		resp, err := requestClientFor(hc, opts, cfg.readDur > 0).Do(req)
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, transportError(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return nil, codefOpts(CodeHTTPStatus, map[string]any{"status": int64(resp.StatusCode)}, "io: download answered %d", resp.StatusCode)
		}
		name, mediaType := attachmentMetadata(opts, resp.Header)
		relative := path.Join("attachments", id.String()+suffix(name, mediaType))
		var respBody io.ReadCloser = resp.Body
		if guard != nil && cfg.readDur > 0 {
			guard.beginBody()
			respBody = &progressReadCloser{
				base:     resp.Body,
				guard:    guard,
				outerCtx: ctx,
			}
		}
		reader, err := downloadReader(respBody, field[table](opts, "decrypt"))
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		size, err := stage(reader, filepath.Join(c.Workspace, filepath.FromSlash(relative)))
		if guard != nil {
			guard.finish()
		}
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, err
		}
		return []any{map[string]any{"relative_path": relative, "size_bytes": size, "name": name, "media_type": mediaType}}, nil
	})
}

var safeSuffix = regexp.MustCompile(`^\.[A-Za-z0-9]{1,10}$`)

// suffix preserves a safe filename extension, then asks the host MIME table.
func suffix(name, mediaType string) string {
	if ext := path.Ext(name); safeSuffix.MatchString(ext) {
		return ext
	}
	return lualib.MIMEExtension(mediaType)
}

// stage writes r to a temporary file in destination's directory, then atomically
// moves it into place once complete.
func stage(r io.Reader, destination string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return 0, err
	}
	f, err := os.CreateTemp(filepath.Dir(destination), ".bcn-*.part")
	if err != nil {
		return 0, err
	}
	size, err := io.Copy(f, r)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(f.Name(), destination)
	}
	if err != nil {
		os.Remove(f.Name())
		return 0, err
	}
	return size, os.Chmod(destination, 0o600)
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
	cfg, err := parsePhaseTimeouts(opts, false)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		reqCtx, guard, cancelPhase := s.withPhaseGuard(ctx, cfg)
		defer cancelPhase(nil)
		if guard != nil {
			defer guard.finish()
		}
		resolved, err := readable(c, field[string](opts, "path"))
		if err != nil {
			return nil, err
		}
		file, err := os.Open(resolved)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		if stamp := field[int64](opts, "stamp"); stamp != 0 {
			before, ok := s.inspected.Load(stamp)
			now, err := file.Stat()
			if err != nil {
				return nil, err
			}
			was, valid := before.(inspectedFile)
			if !ok || !valid || was.owner != c.source || !os.SameFile(was.info, now) || was.info.Size() != now.Size() || !was.info.ModTime().Equal(now.ModTime()) {
				return nil, codef(CodeChanged, "io: the file changed after it was inspected")
			}
		}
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
		req, err := http.NewRequestWithContext(reqCtx, method, field[string](opts, "url"), body)
		if err != nil {
			if pipeR != nil {
				_ = pipeR.Close()
				_ = pipeW.Close()
			}
			return nil, coded(CodeInvalidArgument, err)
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
		resp, err := requestClient(hc, opts).Do(req)
		if guard != nil {
			guard.finish()
		}
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, transportError(err)
		}
		defer resp.Body.Close()
		var out bytes.Buffer
		if _, err := io.Copy(&out, resp.Body); err != nil {
			return nil, transportError(err)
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
	contentType := field[string](opts, "content_type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": part, "filename": name}))
	h.Set("Content-Type", contentType)
	w, err := form.CreatePart(h)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, file); err != nil {
		return err
	}
	return form.Close()
}

// stampTTL bounds how long an inspection stamp stays valid when a caller does not
// release it explicitly, while still outliving upload retry windows.
var stampTTL = 10 * time.Minute

type inspectedFile struct {
	owner uint32
	info  os.FileInfo
	path  string
}

type inspectedReady struct {
	c       caller
	session int32
	out     map[string]any
	info    os.FileInfo
	path    string
}

type expireStamp struct {
	owner uint32
	stamp int64
}

func (s *service) recordStamp(r inspectedReady) {
	handles, ok := s.owners[r.c.source]
	if !ok {
		return
	}
	stamp := s.id()
	s.inspected.Store(stamp, inspectedFile{owner: r.c.source, info: r.info, path: r.path})
	timerHandle, _ := s.node.Timer().After(stampTTL, func() {
		s.push(expireStamp{owner: r.c.source, stamp: stamp})
	})
	handles[stamp] = func() {
		timerHandle.Cancel()
		s.inspected.Delete(stamp)
	}
	r.out["stamp"] = stamp
	s.reply(r.c.source, r.session, []any{r.out}, nil)
}

// inspect({path, max_bytes}) is what a channel checks before it sends a workspace file:
// whether the path stays in the workspace, goes through a symbolic link, and names a
// regular file, its size and sha256 (hashing stops past max_bytes, too_large then),
// and a stamp upload takes to refuse the file if it changed since. The stamp may be
// released early via close / attachments.release and expires after stampTTL.
func (s *service) inspect(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	path, limit := field[string](opts, "path"), field[int64](opts, "max_bytes")
	ctx, cancel := context.WithCancel(context.Background())
	pendingID := s.open(c, cancel)
	go func() {
		defer s.push(forget{c.source, pendingID})
		defer cancel()
		out := map[string]any{"inside": false, "symlink": false, "regular": false}
		cleanWS, err := filepath.Abs(c.Workspace)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		root, err := filepath.EvalSymlinks(cleanWS)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		full := path
		if !filepath.IsAbs(full) {
			full = filepath.Join(root, full)
		}
		cleanFull := filepath.Clean(full)
		rel, err := filepath.Rel(root, cleanFull)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			rel, err = filepath.Rel(cleanWS, cleanFull)
		}
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			s.reply(c.source, session, []any{out}, nil)
			return
		}
		out["inside"] = true
		out["relative_path"] = filepath.ToSlash(rel)
		current := root
		var lstatInfo os.FileInfo
		if rel == "." {
			lstatInfo, err = os.Lstat(current)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
		} else {
			for _, part := range strings.Split(rel, string(filepath.Separator)) {
				current = filepath.Join(current, part)
				info, err := os.Lstat(current)
				if err != nil {
					s.reply(c.source, session, nil, err)
					return
				}
				if info.Mode()&os.ModeSymlink != 0 {
					out["symlink"] = true
					s.reply(c.source, session, []any{out}, nil)
					return
				}
				lstatInfo = info
			}
		}
		if lstatInfo == nil || !lstatInfo.Mode().IsRegular() {
			s.reply(c.source, session, []any{out}, nil)
			return
		}
		if ctx.Err() != nil {
			s.reply(c.source, session, nil, ctx.Err())
			return
		}
		file, err := os.Open(current)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		if !info.Mode().IsRegular() {
			s.reply(c.source, session, []any{out}, nil)
			return
		}
		out["regular"] = true
		sum, md5sum := sha256.New(), md5.New()
		var reader io.Reader = file
		if limit > 0 {
			reader = io.LimitReader(file, limit+1)
		}
		size, err := io.Copy(io.MultiWriter(sum, md5sum), reader)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		if limit > 0 && size > limit {
			out["too_large"] = true
			s.reply(c.source, session, []any{out}, nil)
			return
		}
		out["size_bytes"], out["sha256"], out["md5"] = size, hex.EncodeToString(sum.Sum(nil)), hex.EncodeToString(md5sum.Sum(nil))
		s.push(inspectedReady{c: c, session: session, out: out, info: info, path: current})
	}()
}
