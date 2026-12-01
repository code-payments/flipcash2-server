// Package s3 implements blob.ObjectStorage on top of Amazon S3 for storage and
// a CloudFront CDN for delivery. It spans two buckets: clients POST bytes to a
// presigned policy in the UPLOAD bucket, the server reads them back to validate
// them, and validated bytes are copied into the ORIGIN bucket (fronted by
// CloudFront) and removed from the upload bucket. Downloads are short-lived
// CloudFront signed URLs against the origin bucket. The server never proxies
// blob bytes — it only reads them back (via GetUploaded) to derive metadata
// during finalization.
package s3

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/cloudfront/sign"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smithy "github.com/aws/smithy-go"
	"google.golang.org/protobuf/types/known/timestamppb"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"

	"github.com/code-payments/flipcash2-server/blob"
)

const (
	sigV4Algorithm = "AWS4-HMAC-SHA256"
	s3Service      = "s3"

	// originCacheControl is the Cache-Control every object in the origin bucket
	// is written with. Origin objects are immutable: a key names one blob (or one
	// of its renditions) by id, is only ever rewritten with the same bytes by a
	// replayed finalization, and is never deleted. So both CloudFront and clients
	// may cache them for a year without revalidating. "public" is what lets
	// CloudFront's shared cache keep them (it does not cache "private"); access
	// control stays with the signed URL, which CloudFront checks on every request,
	// cache hit or not.
	originCacheControl = "public, max-age=31536000, immutable"
)

// Config configures the two-bucket S3 + CloudFront backend.
type Config struct {
	// UploadBucket is the bucket clients upload to via presigned POST policies. It
	// holds untrusted, not-yet-validated bytes and should carry a lifecycle rule
	// to expire abandoned uploads.
	UploadBucket string

	// OriginBucket is the bucket the CDN serves from. Only validated bytes,
	// promoted out of the upload bucket, ever land here.
	OriginBucket string

	// Region is the AWS region of the buckets. It scopes the SigV4 credential and
	// signing key for upload POST policies and seeds the default upload endpoint.
	Region string

	// UploadEndpointURL is the base URL (scheme + host) the upload POST targets,
	// already resolved for the upload bucket — e.g. a regional endpoint
	// "https://my-bucket.s3.us-east-1.amazonaws.com" or an S3 Transfer
	// Acceleration endpoint "https://my-bucket.s3-accelerate.amazonaws.com". When
	// empty, the regional virtual-hosted-style endpoint is derived from the bucket
	// and Region. It does not affect the POST policy signature, which
	// is always scoped to the bucket's region, so pointing it at an accelerated
	// (or dualstack/custom) endpoint is safe.
	UploadEndpointURL string

	// UploadTTL is how long a presigned upload policy stays valid.
	UploadTTL time.Duration

	// DownloadTTL is how long a minted CloudFront download URL stays valid.
	DownloadTTL time.Duration

	// CDNBaseURL is the CloudFront distribution base URL (scheme + host, e.g.
	// "https://d111111abcdef8.cloudfront.net") fronting the origin bucket.
	// Download URLs are this joined with the object key, then signed.
	CDNBaseURL string

	// CloudFrontKeyID is the CloudFront public key id paired with PrivateKey.
	CloudFrontKeyID string

	// PrivateKey signs download URLs; its public half is registered with
	// CloudFront under CloudFrontKeyID. It is one of the two kinds CloudFront
	// accepts: an *ecdsa.PrivateKey on P-256, or an *rsa.PrivateKey (2048-bit).
	//
	// ECDSA is the one to use. Resolving an image mints a URL for its original
	// and for every rendition, so signing is most of what a read of media
	// costs: a P-256 signature takes ~18µs where RSA-2048's takes ~0.7ms, and
	// is ~250 characters shorter in the URL. RSA stays accepted so a key can be
	// rotated from one kind to the other.
	PrivateKey crypto.Signer
}

// Storage is the two-bucket S3 + CloudFront implementation of
// blob.ObjectStorage.
type Storage struct {
	cfg    Config
	client *s3.Client
	signer *sign.URLSigner
}

// NewStorage builds a Storage over an existing S3 client. The client is
// constructed and configured (region, credentials) by the caller, mirroring how
// the DynamoDB-backed stores take a ready *dynamodb.Client. The client's
// credentials and the configured Region are used to sign upload POST policies.
func NewStorage(client *s3.Client, cfg Config) *Storage {
	signer := sign.NewURLSigner(cfg.CloudFrontKeyID, cfg.PrivateKey)
	// Sign over a SHA-256 digest of the policy rather than the signer's SHA-1
	// default. The signer adds Hash-Algorithm=SHA256 to each URL, which is
	// how CloudFront knows which digest to verify against; nothing about the
	// distribution or its key group changes with it.
	signer.HashAlg = sign.HashSHA256
	return &Storage{
		cfg:    cfg,
		client: client,
		signer: signer,
	}
}

// LoadCloudFrontPrivateKey fetches the PEM-encoded private key used to sign
// CloudFront download URLs from AWS Secrets Manager and parses it into the
// signer Config.PrivateKey expects. secretID is the secret's name or ARN; the
// secret value must be an unencrypted private key of a kind CloudFront
// accepts (see parsePrivateKey for the forms read). The caller constructs and
// configures the *secretsmanager.Client, mirroring how NewStorage takes a
// ready *s3.Client.
func LoadCloudFrontPrivateKey(ctx context.Context, client *secretsmanager.Client, secretID string) (crypto.Signer, error) {
	out, err := client.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{
		SecretId: aws.String(secretID),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get secret %q: %w", secretID, err)
	}

	// The PEM may be stored as a string secret or as binary; support both.
	var pemBytes []byte
	switch {
	case out.SecretString != nil:
		pemBytes = []byte(*out.SecretString)
	case len(out.SecretBinary) > 0:
		pemBytes = out.SecretBinary
	default:
		return nil, fmt.Errorf("secret %q has no value", secretID)
	}

	key, err := parsePrivateKey(pemBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cloudfront private key: %w", err)
	}
	return key, nil
}

// parsePrivateKey decodes a single PEM block and parses it as a key CloudFront
// accepts for signed URLs: ECDSA on P-256, or RSA. The encodings read are
// PKCS#8 ("PRIVATE KEY", from `openssl genpkey` or `openssl pkcs8 -topk8`)
// for either kind, SEC1 ("EC PRIVATE KEY", from `openssl ecparam -genkey`)
// for ECDSA, and PKCS#1 ("RSA PRIVATE KEY", from `openssl genrsa`) for RSA.
// They are tried in turn (PKCS#1, PKCS#8, then SEC1) without regard to the
// block's label.
//
// An ECDSA key on any other curve is refused here, at startup, since
// CloudFront would reject every URL it signs.
func parsePrivateKey(pemBytes []byte) (crypto.Signer, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("no PEM block found")
	}

	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}

	var key any
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		key = parsed
	} else if parsed, ecErr := x509.ParseECPrivateKey(block.Bytes); ecErr == nil {
		key = parsed
	} else {
		return nil, fmt.Errorf("not a PKCS#1, PKCS#8 or SEC1 private key: %w", err)
	}

	switch k := key.(type) {
	case *rsa.PrivateKey:
		return k, nil
	case *ecdsa.PrivateKey:
		if k.Curve != elliptic.P256() {
			return nil, fmt.Errorf("ECDSA private key is on %s, want P-256", k.Curve.Params().Name)
		}
		return k, nil
	default:
		return nil, fmt.Errorf("private key is %T, want ECDSA (P-256) or RSA", key)
	}
}

func (s *Storage) PresignUpload(ctx context.Context, key, mimeType string, sizeBytes uint64) (*blobpb.UploadTarget, error) {
	creds, err := s.client.Options().Credentials.Retrieve(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve credentials: %w", err)
	}
	region := s.cfg.Region

	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	expiresAt := now.Add(s.cfg.UploadTTL)
	credential := fmt.Sprintf("%s/%s/%s/%s/aws4_request", creds.AccessKeyID, shortDate, region, s3Service)
	size := int64(sizeBytes)

	// The signed policy is what S3 enforces: it pins the bucket and key, requires
	// the Content-Type to match exactly, and bounds the body to exactly sizeBytes
	// via content-length-range (min == max). Anything else is rejected by S3.
	conditions := []any{
		map[string]string{"bucket": s.cfg.UploadBucket},
		[]any{"eq", "$key", key},
		map[string]string{"Content-Type": mimeType},
		[]any{"content-length-range", size, size},
		map[string]string{"x-amz-algorithm": sigV4Algorithm},
		map[string]string{"x-amz-credential": credential},
		map[string]string{"x-amz-date": amzDate},
	}
	if creds.SessionToken != "" {
		conditions = append(conditions, map[string]string{"x-amz-security-token": creds.SessionToken})
	}

	policy := map[string]any{
		"expiration": expiresAt.Format("2006-01-02T15:04:05.000Z"),
		"conditions": conditions,
	}
	policyJSON, err := json.Marshal(policy)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal upload policy: %w", err)
	}
	encodedPolicy := base64.StdEncoding.EncodeToString(policyJSON)
	signature := hex.EncodeToString(hmacSHA256(sigV4SigningKey(creds.SecretAccessKey, shortDate, region), encodedPolicy))

	formFields := map[string]string{
		"key":              key,
		"Content-Type":     mimeType,
		"x-amz-algorithm":  sigV4Algorithm,
		"x-amz-credential": credential,
		"x-amz-date":       amzDate,
		"policy":           encodedPolicy,
		"x-amz-signature":  signature,
	}
	if creds.SessionToken != "" {
		formFields["x-amz-security-token"] = creds.SessionToken
	}

	return &blobpb.UploadTarget{
		Method:     blobpb.UploadTarget_POST,
		Url:        s.uploadEndpoint(region),
		FormFields: formFields,
		ExpiresAt:  timestamppb.New(expiresAt),
	}, nil
}

// uploadEndpoint is the URL the upload POST is sent to: the configured override
// when set, otherwise the regional virtual-hosted-style endpoint for the bucket.
func (s *Storage) uploadEndpoint(region string) string {
	if s.cfg.UploadEndpointURL != "" {
		return s.cfg.UploadEndpointURL
	}
	return fmt.Sprintf("https://%s.s3.%s.amazonaws.com", s.cfg.UploadBucket, region)
}

func (s *Storage) GetUploaded(ctx context.Context, key string) ([]byte, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.cfg.UploadBucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, blob.ErrObjectNotFound
		}
		return nil, fmt.Errorf("failed to get uploaded object: %w", err)
	}
	defer out.Body.Close()

	data, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read uploaded object: %w", err)
	}
	return data, nil
}

func (s *Storage) UploadExists(ctx context.Context, key string) (bool, error) {
	// HeadObject confirms presence without fetching the body, so completion can
	// check a multi-megabyte upload landed without paying to read it.
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.cfg.UploadBucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to head uploaded object: %w", err)
	}
	return true, nil
}

func (s *Storage) CopyToOrigin(ctx context.Context, key, mimeType string) error {
	// Copy the validated bytes from the upload bucket into the origin bucket
	// under the same key. CopySource is "<bucket>/<key>"; blob keys are hex, so
	// no escaping is required. CopyObject overwrites the destination, so it is
	// safe to repeat. The REPLACE directive sets the origin object's headers
	// here rather than copying the upload's; it drops every header not named, so
	// the content type is restated alongside the caching header.
	_, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            aws.String(s.cfg.OriginBucket),
		Key:               aws.String(key),
		CopySource:        aws.String(s.cfg.UploadBucket + "/" + key),
		MetadataDirective: s3types.MetadataDirectiveReplace,
		ContentType:       aws.String(mimeType),
		CacheControl:      aws.String(originCacheControl),
	})
	if err != nil {
		return fmt.Errorf("failed to copy object to origin bucket: %w", err)
	}
	return nil
}

func (s *Storage) PutOrigin(ctx context.Context, key, mimeType string, data []byte) error {
	// Write the derived bytes straight into the origin bucket. These never pass
	// through the upload bucket: they are server-produced from an already-validated
	// original, so there is nothing to quarantine. PutObject overwrites, so a
	// replayed finalization re-putting the same rendition is a no-op.
	if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:       aws.String(s.cfg.OriginBucket),
		Key:          aws.String(key),
		Body:         bytes.NewReader(data),
		ContentType:  aws.String(mimeType),
		CacheControl: aws.String(originCacheControl),
	}); err != nil {
		return fmt.Errorf("failed to put object to origin bucket: %w", err)
	}
	return nil
}

func (s *Storage) DeleteUpload(ctx context.Context, key string) error {
	// S3 DeleteObject is idempotent: deleting an absent key returns success.
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.cfg.UploadBucket),
		Key:    aws.String(key),
	}); err != nil {
		return fmt.Errorf("failed to delete object from upload bucket: %w", err)
	}
	return nil
}

func (s *Storage) SignDownloadURL(_ context.Context, key string) (*blobpb.DownloadUrl, error) {
	expiresAt := time.Now().Add(s.cfg.DownloadTTL)
	rawURL := strings.TrimRight(s.cfg.CDNBaseURL, "/") + "/" + key
	signed, err := s.signer.Sign(rawURL, expiresAt)
	if err != nil {
		return nil, fmt.Errorf("failed to sign download url: %w", err)
	}
	return &blobpb.DownloadUrl{
		Url:       signed,
		ExpiresAt: timestamppb.New(expiresAt),
	}, nil
}

// sigV4SigningKey derives the SigV4 signing key for the S3 service.
func sigV4SigningKey(secret, shortDate, region string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), shortDate)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, s3Service)
	return hmacSHA256(kService, "aws4_request")
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

// isNotFound reports whether an S3 error means the object does not exist.
func isNotFound(err error) bool {
	var noSuchKey *s3types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return true
		}
	}
	return false
}
