package hostio

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"uuid"

	"github.com/andreburgaud/crypt2go/padding"
)

// Metadata precedence matches 0.3: explicit extension, response filename, then a
// MIME extension. A media kind is a fallback basename, never a guessed MIME type.
func attachmentMetadata(opts table, headers http.Header) (string, string) {
	name, mediaType := field[string](opts, "name"), field[string](opts, "media_type")
	if responseType, _, err := mime.ParseMediaType(headers.Get("Content-Type")); err == nil && responseType != "application/octet-stream" {
		mediaType = responseType
	}
	_, params, _ := mime.ParseMediaType(headers.Get("Content-Disposition"))
	responseName := path.Base(strings.ReplaceAll(params["filename"], `\`, "/"))
	if responseName == "." {
		responseName = ""
	}
	if path.Ext(name) == "" {
		if path.Ext(responseName) != "" || name == "" {
			name = responseName
		}
		if name == "" {
			name = field[string](opts, "kind")
		}
		if name == "" {
			name = "attachment"
		}
		if path.Ext(name) == "" {
			ext := suffix("", mediaType)
			if ext == "" && field[string](opts, "kind") == "audio" {
				ext = ".mp3"
			}
			name += ext
		}
	}
	if mediaType == "" || mediaType == "application/octet-stream" {
		if guessed := mime.TypeByExtension(path.Ext(name)); guessed != "" {
			mediaType = guessed
		}
	}
	return name, mediaType
}

func downloadReader(body io.ReadCloser, opts table) (io.ReadCloser, error) {
	if len(opts) == 0 {
		return body, nil
	}
	if field[string](opts, "algorithm") != "aes-cbc" {
		return nil, fmt.Errorf("download: unsupported decryption algorithm")
	}
	key, iv := []byte(field[string](opts, "key")), []byte(field[string](opts, "iv"))
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != block.BlockSize() {
		return nil, fmt.Errorf("download: invalid AES IV length")
	}
	padSize := field[int64](opts, "padding_block_size")
	if padSize == 0 {
		padSize = int64(block.BlockSize())
	}
	if padSize != 16 && padSize != 32 {
		return nil, fmt.Errorf("download: invalid PKCS7 block size")
	}
	r, w := io.Pipe()
	go func() {
		err := decryptStream(w, body, cipher.NewCBCDecrypter(block, iv), int(padSize))
		_ = w.CloseWithError(err)
	}()
	return r, nil
}

// Hold the final padding block until EOF; all earlier bytes stream into the staged
// file. Invalid/truncated ciphertext never publishes a completed attachment.
func decryptStream(dst io.Writer, src io.Reader, mode cipher.BlockMode, padSize int) error {
	buf := make([]byte, 32*1024+padSize)
	held := 0
	for {
		n, err := io.ReadFull(src, buf[held:held+32*1024])
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return err
		}
		if n%mode.BlockSize() != 0 {
			return fmt.Errorf("download: truncated CBC ciphertext")
		}
		mode.CryptBlocks(buf[held:held+n], buf[held:held+n])
		total := held + n
		if err != nil {
			if total%padSize != 0 {
				return fmt.Errorf("download: invalid padded length")
			}
			plain, err := padding.NewPkcs7Padding(padSize).Unpad(buf[:total])
			if err != nil {
				return err
			}
			_, err = dst.Write(plain)
			return err
		}
		write := total - padSize
		if _, err := dst.Write(buf[:write]); err != nil {
			return err
		}
		held = copy(buf, buf[write:total])
	}
}

func (s *service) stamped(c caller, stamp int64) (*os.File, error) {
	v, ok := s.inspected.Load(stamp)
	was, valid := v.(inspectedFile)
	if !ok || !valid || was.owner != c.source {
		return nil, codef(CodeChanged, "io: inspection stamp expired or belongs to another instance")
	}
	f, err := os.Open(was.path)
	if err != nil {
		return nil, err
	}
	now, err := f.Stat()
	if err != nil || !os.SameFile(was.info, now) || was.info.Size() != now.Size() || !was.info.ModTime().Equal(now.ModTime()) {
		f.Close()
		return nil, codef(CodeChanged, "io: the file changed after it was inspected")
	}
	return f, nil
}

func (s *service) readChunk(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		offset, size := field[int64](opts, "offset"), field[int64](opts, "size")
		if offset < 0 || size <= 0 || size > 1024*1024 {
			return nil, codef(CodeInvalidArgument, "io: chunk offset must be nonnegative and size 1..1048576")
		}
		f, err := s.stamped(c, field[int64](opts, "stamp"))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		data := make([]byte, size)
		n, err := f.ReadAt(data, offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		out := string(data[:n])
		encoding := field[string](opts, "encoding")
		if encoding == "base64" {
			out = base64.StdEncoding.EncodeToString(data[:n])
		} else if encoding != "" {
			return nil, codef(CodeInvalidArgument, "io: unsupported chunk encoding")
		}
		return []any{map[string]any{"data": out, "size_bytes": int64(n), "eof": n < int(size)}}, nil
	})
}

func (s *service) copyAttachment(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	s.async(c, session, 0, func(context.Context) ([]any, error) {
		id, err := uuid.Parse(field[string](opts, "attachment_id"))
		if err != nil {
			return nil, coded(CodeInvalidArgument, err)
		}
		f, err := s.stamped(c, field[int64](opts, "stamp"))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		name, mediaType := attachmentMetadata(opts, nil)
		relative := path.Join("attachments", id.String()+suffix(name, mediaType))
		size, err := stage(f, filepath.Join(c.Workspace, filepath.FromSlash(relative)))
		if err != nil {
			return nil, err
		}
		return []any{map[string]any{"relative_path": relative, "size_bytes": size, "name": name, "media_type": mediaType}}, nil
	})
}
