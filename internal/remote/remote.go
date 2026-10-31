// Package remote ships the history to an S3-compatible object store and brings it back
// for reading. A closed segment never changes, so each one travels once.
package remote

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/Mbekenniche/backreel/internal/store"
)

// Bucket is a place in an object store that holds one history.
type Bucket struct {
	client *minio.Client
	bucket string
	prefix string
}

// Open connects to the bucket that an s3://bucket/prefix URL names. The endpoint is the
// given one, or else $AWS_ENDPOINT_URL_S3, $AWS_ENDPOINT_URL, or AWS. The credentials
// come from the usual AWS variables and files, or from the instance role.
func Open(location, endpoint string) (*Bucket, error) {
	u, err := url.Parse(location)
	if err != nil || u.Scheme != "s3" || u.Host == "" {
		return nil, fmt.Errorf("%q is not an s3://bucket/prefix URL", location)
	}
	prefix := strings.Trim(u.Path, "/")
	if prefix != "" {
		prefix += "/"
	}
	endpoint = cmp.Or(endpoint, os.Getenv("AWS_ENDPOINT_URL_S3"), os.Getenv("AWS_ENDPOINT_URL"), "https://s3.amazonaws.com")
	e, err := url.Parse(endpoint)
	if err != nil || e.Host == "" {
		return nil, fmt.Errorf("%q is not an endpoint URL", endpoint)
	}
	creds := credentials.NewChainCredentials([]credentials.Provider{
		&credentials.EnvAWS{}, &credentials.FileAWSCredentials{}, &credentials.IAM{},
	})
	client, err := minio.New(e.Host, &minio.Options{Creds: creds, Secure: e.Scheme == "https", Region: os.Getenv("AWS_REGION")})
	if err != nil {
		return nil, err
	}
	return &Bucket{client: client, bucket: u.Host, prefix: prefix}, nil
}

// Lock describes how the bucket protects what it holds. It returns an error when the
// bucket has no Object Lock with a default retention: then the history can be deleted.
func (b *Bucket) Lock(ctx context.Context) (string, error) {
	enabled, mode, validity, unit, err := b.client.GetObjectLockConfig(ctx, b.bucket)
	if err != nil {
		return "", fmt.Errorf("no Object Lock on bucket %s: %w", b.bucket, err)
	}
	if enabled != "Enabled" || mode == nil || validity == nil || unit == nil {
		return "", fmt.Errorf("bucket %s has no default retention", b.bucket)
	}
	return fmt.Sprintf("Object Lock, %s, %d %s", *mode, *validity, strings.ToLower(string(*unit))), nil
}

// Ship sends the closed segments of dir to the bucket in order, and removes each from
// dir once the bucket holds it. It stops at the first failure: what is left in dir goes
// with the next call.
func (b *Bucket) Ship(ctx context.Context, dir string) (int, error) {
	paths, err := store.ClosedSegments(dir)
	if err != nil {
		return 0, err
	}
	for n, p := range paths {
		// A bucket under Object Lock refuses an upload that carries no checksum.
		opts := minio.PutObjectOptions{ContentType: "application/zstd", SendContentMd5: true}
		if _, err := b.client.FPutObject(ctx, b.bucket, b.prefix+filepath.Base(p), p, opts); err != nil {
			return n, err
		}
		if err := os.Remove(p); err != nil {
			return n, err
		}
	}
	return len(paths), nil
}

// Sync downloads into dir the segments of the bucket that dir does not hold yet.
func (b *Bucket) Sync(ctx context.Context, dir string) (int, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, err
	}
	names, err := b.segments(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, name := range names {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); err == nil {
			continue
		}
		// FGetObject writes to a temporary file and renames it: a segment in dir is whole.
		if err := b.client.FGetObject(ctx, b.bucket, b.prefix+name, path, minio.GetObjectOptions{}); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// Last returns the sequence number and the time of the last record in the bucket.
func (b *Bucket) Last(ctx context.Context) (uint64, time.Time, error) {
	names, err := b.segments(ctx)
	if err != nil || len(names) == 0 {
		return 0, time.Time{}, err
	}
	tmp, err := os.MkdirTemp("", "backreel-last-")
	if err != nil {
		return 0, time.Time{}, err
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, names[len(names)-1])
	if err := b.client.FGetObject(ctx, b.bucket, b.prefix+names[len(names)-1], path, minio.GetObjectOptions{}); err != nil {
		return 0, time.Time{}, err
	}
	recs, err := store.ReadSegment(path)
	if err != nil {
		return 0, time.Time{}, err
	}
	if len(recs) == 0 {
		return 0, time.Time{}, errors.New("the last segment of the bucket is empty")
	}
	last := recs[len(recs)-1]
	return last.Seq, last.Time, nil
}

// segments lists the names of the segments in the bucket, in sequence order.
func (b *Bucket) segments(ctx context.Context) ([]string, error) {
	var names []string
	for obj := range b.client.ListObjects(ctx, b.bucket, minio.ListObjectsOptions{Prefix: b.prefix}) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		if name := strings.TrimPrefix(obj.Key, b.prefix); store.IsSegment(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// Within is the place of the bucket at prefix, below this one.
func (b *Bucket) Within(prefix string) *Bucket {
	return &Bucket{client: b.client, bucket: b.bucket, prefix: b.prefix + strings.Trim(prefix, "/") + "/"}
}

// Put sends the file at path to the bucket, as name below the prefix.
func (b *Bucket) Put(ctx context.Context, name, path string) error {
	// A bucket under Object Lock refuses an upload that carries no checksum.
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", SendContentMd5: true}
	_, err := b.client.FPutObject(ctx, b.bucket, b.prefix+name, path, opts)
	return err
}

// Get downloads the object name below the prefix to path, whole or not at all.
func (b *Bucket) Get(ctx context.Context, name, path string) error {
	return b.client.FGetObject(ctx, b.bucket, b.prefix+name, path, minio.GetObjectOptions{})
}

// Names lists the names of the objects below the prefix, deeper ones included, in order.
func (b *Bucket) Names(ctx context.Context) ([]string, error) {
	var names []string
	opts := minio.ListObjectsOptions{Prefix: b.prefix, Recursive: true}
	for obj := range b.client.ListObjects(ctx, b.bucket, opts) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		names = append(names, strings.TrimPrefix(obj.Key, b.prefix))
	}
	slices.Sort(names)
	return names, nil
}

// CacheDir is where Sync keeps a copy of this history on the reading machine.
func (b *Bucket) CacheDir() (string, error) {
	base, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "backreel", b.bucket, b.prefix), nil
}
