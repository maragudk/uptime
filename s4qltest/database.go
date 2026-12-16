// Package s4qltest provides testing helpers for the s4ql package.
//
// The databases are on a local S3 server, at the URL in the environment variable AWS_ENDPOINT_URL, or at
// http://localhost:7072 if it's not set. Each test gets a database of its own, under a prefix of its own
// in the bucket, which is deleted when the test ends.
package s4qltest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.opentelemetry.io/otel"

	"app/s4ql"
)

const (
	bucket          = "uptime-test"
	region          = "us-east-1"
	accessKeyID     = "access"
	secretAccessKey = "secretsecret"
)

// NewDatabase for testing, connected, holding the lease, and migrated.
// It's closed when the test ends.
func NewDatabase(t *testing.T) *s4ql.Database {
	t.Helper()

	client := newClient()
	createBucket(t, client)

	prefix := newPrefix(t)
	t.Cleanup(func() {
		deletePrefix(t, client, prefix)
	})

	db := newDatabase(t, prefix)
	connect(t, db)
	ping(t, db)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

// Restart the given database: close it, releasing the lease, and open a new instance of the same
// database with an empty cache, which holds the lease when this returns.
// The new instance isn't migrated, so it's as an instance on startup.
func Restart(t *testing.T, db *s4ql.Database) *s4ql.Database {
	t.Helper()

	if err := db.Close(); err != nil {
		t.Fatal("error closing database:", err)
	}

	restarted := newDatabase(t, db.Prefix())
	connect(t, restarted)
	ping(t, restarted)
	return restarted
}

// NewSpare instance of the given database, connected but not waiting for the lease.
// While the given database holds the lease, the spare doesn't serve.
func NewSpare(t *testing.T, db *s4ql.Database) *s4ql.Database {
	t.Helper()

	spare := newDatabase(t, db.Prefix())
	connect(t, spare)
	return spare
}

// CountCommits of the given database: the objects s4ql keeps under the commits/ key prefix, one per commit.
func CountCommits(t *testing.T, db *s4ql.Database) int {
	t.Helper()

	var count int
	p := s3.NewListObjectsV2Paginator(countClient(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(db.Prefix() + "/commits/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(t.Context())
		if err != nil {
			t.Fatal("error listing commits:", err)
		}
		count += len(page.Contents)
	}
	return count
}

// countClient is the S3 client of [CountCommits], made once, so counting often doesn't open new
// connections every time.
var countClient = sync.OnceValue(func() *s3.Client {
	return newClient()
})

func endpoint() string {
	if endpoint := os.Getenv("AWS_ENDPOINT_URL"); endpoint != "" {
		return endpoint
	}
	return "http://localhost:7072"
}

func newClient() *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint()),
		Credentials:  credentials.NewStaticCredentialsProvider(accessKeyID, secretAccessKey, ""),
		Region:       region,
		UsePathStyle: true,
	})
}

func createBucket(t *testing.T, client *s3.Client) {
	t.Helper()

	_, err := client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	var owned *types.BucketAlreadyOwnedByYou
	var exists *types.BucketAlreadyExists
	if err != nil && !errors.As(err, &owned) && !errors.As(err, &exists) {
		t.Fatal("error creating bucket at "+endpoint()+", is the local S3 server running? make test starts one:", err)
	}
}

// newPrefix for a test, from its name and random characters, so tests and runs don't share one.
func newPrefix(t *testing.T) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	name := strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9_-]+`).ReplaceAllString(t.Name(), "_"), "_")
	if len(name) > 100 {
		name = name[:100]
	}
	return "test/" + name + "-" + time.Now().UTC().Format("20060102T150405") + "-" + hex.EncodeToString(b)
}

func newDatabase(t *testing.T, prefix string) *s4ql.Database {
	t.Helper()

	return s4ql.NewDatabase(s4ql.NewDatabaseOptions{
		Bucket:          bucket,
		Prefix:          prefix,
		Endpoint:        endpoint(),
		Region:          region,
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		PathStyle:       true,
		CacheDir:        t.TempDir(),
		Log:             slog.New(slog.DiscardHandler),
		TracerProvider:  otel.GetTracerProvider(),
	})
}

func connect(t *testing.T, db *s4ql.Database) {
	t.Helper()

	if err := db.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
}

func ping(t *testing.T, db *s4ql.Database) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := db.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func deletePrefix(t *testing.T, client *s3.Client, prefix string) {
	t.Helper()

	ctx := context.WithoutCancel(t.Context())
	p := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix + "/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			t.Log("error listing objects to delete:", err)
			return
		}
		for _, o := range page.Contents {
			if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: o.Key}); err != nil {
				t.Log("error deleting object:", err)
			}
		}
	}
}
