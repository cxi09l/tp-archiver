// Package s3 is a sink for Amazon S3 and S3-compatible object stores.
package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/tupora/tp-archiver/internal/core"
)

// Config locates the bucket. Credentials come from AWS_ACCESS_KEY_ID and
// AWS_SECRET_ACCESS_KEY, or from the workload's IAM role when they are unset.
type Config struct {
	// Endpoint is a host without a scheme. It defaults to s3.amazonaws.com.
	Endpoint string
	Region   string
	Bucket   string
	Prefix   string
	// Insecure uses plain HTTP, for local test servers.
	Insecure bool
}

// Sink implements core.Sink.
type Sink struct {
	client *minio.Client
	cfg    Config
}

// New returns a sink for the configured bucket. It does not contact the server.
func New(cfg Config) (*Sink, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3 sink: bucket is required")
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "s3.amazonaws.com"
	}
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds: credentials.NewChainCredentials([]credentials.Provider{
			&credentials.EnvAWS{},
			&credentials.IAM{},
		}),
		Region: cfg.Region,
		Secure: !cfg.Insecure,
	})
	if err != nil {
		return nil, err
	}
	return &Sink{client: client, cfg: cfg}, nil
}

// Put implements core.Sink.
func (s *Sink) Put(ctx context.Context, name string, data []byte) error {
	_, err := s.client.PutObject(ctx, s.cfg.Bucket, path.Join(s.cfg.Prefix, name),
		bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	return err
}

// Get implements core.Sink.
func (s *Sink) Get(ctx context.Context, name string) ([]byte, error) {
	obj, err := s.client.GetObject(ctx, s.cfg.Bucket, path.Join(s.cfg.Prefix, name), minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	data, err := io.ReadAll(obj)
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil, core.ErrNotFound
	}
	return data, err
}
