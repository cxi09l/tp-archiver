// Package local is a sink backed by a directory, such as a mounted volume.
package local

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/tupora/tp-archiver/internal/core"
)

// Sink stores objects as files under a root directory.
type Sink struct {
	root string
}

// New returns a sink rooted at dir. The directory is created on first write.
func New(dir string) (*Sink, error) {
	if dir == "" {
		return nil, errors.New("local sink: path is required")
	}
	return &Sink{root: dir}, nil
}

// Put implements core.Sink. The write is atomic: readers never see a partial file.
func (s *Sink) Put(_ context.Context, name string, data []byte) error {
	p := filepath.Join(s.root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), p)
}

// Get implements core.Sink.
func (s *Sink) Get(_ context.Context, name string, w io.Writer) error {
	f, err := os.Open(filepath.Join(s.root, filepath.FromSlash(name)))
	if errors.Is(err, os.ErrNotExist) {
		return core.ErrNotFound
	}
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(w, f)
	return err
}
