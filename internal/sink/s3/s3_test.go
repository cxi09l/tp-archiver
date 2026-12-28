package s3

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"

	"github.com/tupora/tp-archiver/internal/core"
)

func TestPutGet(t *testing.T) {
	backend := s3mem.New()
	if err := backend.CreateBucket("archive"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gofakes3.New(backend).Server())
	defer srv.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")

	s, err := New(Config{
		Endpoint: strings.TrimPrefix(srv.URL, "http://"),
		Region:   "us-east-1",
		Bucket:   "archive",
		Prefix:   "prod",
		Insecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := s.Get(ctx, "job/state.json"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
	if err := s.Put(ctx, "job/state.json", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(ctx, "job/state.json"); err != nil || string(got) != "hello" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := backend.HeadObject("archive", "prod/job/state.json"); err != nil {
		t.Fatalf("prefix was not applied: %v", err)
	}

	s.cfg.Bucket = "missing"
	if _, err := s.Get(ctx, "job/state.json"); err == nil || errors.Is(err, core.ErrNotFound) {
		t.Fatalf("a missing bucket must be an error, got %v", err)
	}
}
