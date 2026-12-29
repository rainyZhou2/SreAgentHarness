package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go-sre-harness/internal/artifact"
)

type copyManifest struct {
	Tenant string   `json:"tenant"`
	Refs   []string `json:"refs"`
}

func readCopyManifest(r io.Reader, digest string) (copyManifest, error) {
	const limit = 4 << 20
	var m copyManifest
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || len(data) > limit || artifact.Hash(data) != digest {
		return m, errors.New("unreadable, oversized or unbound snapshot")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&m) != nil || dec.Decode(new(any)) != io.EOF || m.Tenant == "" || len(m.Refs) == 0 {
		return copyManifest{}, errors.New("invalid artifact manifest")
	}
	return m, nil
}

func copyStore(endpoint, bucket, region, role string) (*artifact.S3, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.ContainsAny(bucket, "/\\?#") || bucket == ".." || bucket == "." {
		return nil, errors.New("expected private S3 configuration with HTTPS and no embedded credentials")
	}
	key := "HARNESS_ARTIFACT_" + role + "_"
	noVerify := false
	return artifact.NewS3(artifact.S3Config{Endpoint: endpoint, Region: region, Bucket: bucket, Prefix: os.Getenv(key + "PREFIX"),
		AccessKeyEnv: key + "ACCESS_KEY_ID", SecretKeyEnv: key + "SECRET_ACCESS_KEY", SessionTokenEnv: key + "SESSION_TOKEN",
		Encryption: os.Getenv(key + "ENCRYPTION"), KMSKeyID: os.Getenv(key + "KMS_KEY_ID"), VerifyWrites: &noVerify,
		HTTP: &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}})
}

func runArtifactCopy(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("artifact-copy", flag.ContinueOnError)
	fs.SetOutput(stderr)
	digest := fs.String("digest", "", "SHA-256 of the tenant snapshot manifest on stdin")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *digest == "" {
		return 2
	}
	snapshot, err := readCopyManifest(in, *digest)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	source := strings.TrimRight(os.Getenv("HARNESS_ARTIFACT_SOURCE_ENDPOINT"), "/")
	target := strings.TrimRight(os.Getenv("HARNESS_ARTIFACT_DESTINATION_ENDPOINT"), "/")
	if strings.EqualFold(source, target) && os.Getenv("HARNESS_ARTIFACT_SOURCE_BUCKET") == os.Getenv("HARNESS_ARTIFACT_DESTINATION_BUCKET") {
		fmt.Fprintln(stderr, "source and destination require distinct buckets or services")
		return 2
	}
	openStore := func(role string) (*artifact.S3, error) {
		key := "HARNESS_ARTIFACT_" + role + "_"
		return copyStore(os.Getenv(key+"ENDPOINT"), os.Getenv(key+"BUCKET"), os.Getenv(key+"REGION"), role)
	}
	src, err := openStore("SOURCE")
	if err != nil {
		fmt.Fprintln(stderr, "source:", err)
		return 2
	}
	dst, err := openStore("DESTINATION")
	if err != nil {
		fmt.Fprintln(stderr, "destination:", err)
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Hour)
	defer cancel()
	count, err := artifact.CopySnapshot(ctx, src, dst, snapshot.Tenant, snapshot.Refs)
	if _, writeErr := fmt.Fprintf(out, "manifest=%s verified=%d total=%d\n", *digest, count, len(snapshot.Refs)); writeErr != nil {
		fmt.Fprintln(stderr, writeErr)
		return 1
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
