package hostio

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func readFile(resolved, original, workspace string, opts table) ([]byte, error) {
	if field[bool](opts, "no_follow") {
		full, err := within(workspace, original)
		if err != nil {
			return nil, err
		}
		full, err = filepath.Abs(full)
		if err != nil {
			return nil, err
		}
		if full != resolved {
			return nil, fmt.Errorf("fs.read: symbolic links are not allowed")
		}
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	limit := field[int64](opts, "max_bytes")
	if limit < 0 {
		return nil, fmt.Errorf("fs.read: negative byte limit")
	}
	if field[bool](opts, "tail") {
		if limit == 0 {
			return nil, fmt.Errorf("fs.read: tail requires max_bytes")
		}
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(max(0, info.Size()-limit), io.SeekStart); err != nil {
			return nil, err
		}
	}
	var reader io.Reader = f
	if limit > 0 {
		reader = io.LimitReader(f, limit)
	}
	return io.ReadAll(reader)
}
