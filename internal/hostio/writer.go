package hostio

import (
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sync"
	"uuid"
)

// attachmentWriter stages an attachment the plugin writes piece by piece; it reaches
// attachments/ only on commit, and closing it first discards it.
type attachmentWriter struct {
	mu        sync.Mutex
	file      *os.File
	done      bool
	relative  string
	name      string
	mediaType string
	size      int64
}

// discard drops the staged file unless it was committed.
func (w *attachmentWriter) discard() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return
	}
	w.done = true
	w.file.Close()
	os.Remove(w.file.Name())
}

// createAttachment({attachment_id, name, media_type, kind}) opens a writer for
// attachments/<attachment_id><suffix> and answers its id.
func (s *service) createAttachment(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	id, err := uuid.Parse(field[string](opts, "attachment_id"))
	if err != nil {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: attachment_id: %w", err))
		return
	}
	name, mediaType := attachmentMetadata(opts, http.Header{})
	relative := path.Join("attachments", id.String()+suffix(name, mediaType))
	dir := filepath.Dir(filepath.Join(c.Workspace, filepath.FromSlash(relative)))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	f, err := os.CreateTemp(dir, ".bcn-*.part")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	w := &attachmentWriter{file: f, relative: relative, name: name, mediaType: mediaType}
	var handle int64
	handle = s.open(c, func() {
		delete(s.writers, handle)
		w.discard()
	})
	s.writers[handle] = w
	s.reply(c.source, session, []any{handle}, nil)
}

func (s *service) writer(c caller, args []any) (int64, *attachmentWriter, error) {
	id := arg[int64](args, 0)
	w, ok := s.writers[id]
	if _, mine := s.owners[c.source][id]; !ok || !mine {
		return 0, nil, codef(CodeNotFound, "io: no attachment writer %d", id)
	}
	return id, w, nil
}

// writeAttachment(id, data) appends data.
func (s *service) writeAttachment(c caller, session int32, args []any) {
	_, w, err := s.writer(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	data := arg[string](args, 1)
	go func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.done {
			s.reply(c.source, session, nil, codef(CodeClosed, "io: attachment writer is closed"))
			return
		}
		n, err := w.file.WriteString(data)
		w.size += int64(n)
		s.reply(c.source, session, nil, err)
	}()
}

// commitAttachment(id) moves the written file into place and answers
// {relative_path, size_bytes, name, media_type}.
func (s *service) commitAttachment(c caller, session int32, args []any) {
	id, w, err := s.writer(c, args)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	delete(s.owners[c.source], id)
	delete(s.writers, id)
	go func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.done {
			s.reply(c.source, session, nil, codef(CodeClosed, "io: attachment writer is closed"))
			return
		}
		w.done = true
		destination := filepath.Join(c.Workspace, filepath.FromSlash(w.relative))
		err := w.file.Sync()
		if closeErr := w.file.Close(); err == nil {
			err = closeErr
		}
		if err == nil {
			err = os.Rename(w.file.Name(), destination)
		}
		if err == nil {
			err = os.Chmod(destination, 0o600)
		}
		if err != nil {
			os.Remove(w.file.Name())
			s.reply(c.source, session, nil, err)
			return
		}
		s.reply(c.source, session, []any{map[string]any{
			"relative_path": w.relative, "size_bytes": w.size, "name": w.name, "media_type": w.mediaType,
		}}, nil)
	}()
}
