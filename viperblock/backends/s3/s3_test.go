package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newResponseError builds a *smithyhttp.ResponseError carrying statusCode,
// the concrete type errors.As in classifyWriteErr unwraps to.
func newResponseError(statusCode int) error {
	return &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{
			Response: &http.Response{StatusCode: statusCode},
		},
		Err: &smithy.GenericAPIError{Code: "SomeError", Message: "backend rejected the request"},
	}
}

// TestNormalizeEndpoint pins Host's accepted input space. Callers pass a bare
// host:port (spinifex's admin.DialTarget yields one) as well as a full URL, and
// the SDK rejects a schemeless endpoint outright, so both shapes must resolve.
func TestNormalizeEndpoint(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			// The shape admin.DialTarget and Predastore.Host produce.
			name: "bare_host_port_gets_https",
			in:   "192.168.1.29:8443",
			want: "https://192.168.1.29:8443",
		},
		{
			name: "https_url_unchanged",
			in:   "https://127.0.0.1:8443",
			want: "https://127.0.0.1:8443",
		},
		{
			// An explicit http endpoint must not be silently upgraded.
			name: "http_url_unchanged",
			in:   "http://127.0.0.1:8443",
			want: "http://127.0.0.1:8443",
		},
		{
			name: "bare_hostname_gets_https",
			in:   "predastore.internal",
			want: "https://predastore.internal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, normalizeEndpoint(tc.in))
		})
	}
}

// TestWrapNotFound pins the AWS-error → os.ErrNotExist mapping that callers
// (e.g. viperblock.LoadState) rely on to tell "object missing" apart from
// "backend unreachable". Required by the medium-term fix.
func TestRetryerClassifiesHTTPStatus(t *testing.T) {
	cases := []struct {
		status    int
		retryable bool
	}{
		{status: http.StatusBadRequest, retryable: false},
		{status: http.StatusForbidden, retryable: false},
		{status: http.StatusTooManyRequests, retryable: true},
		{status: http.StatusInternalServerError, retryable: true},
	}

	retryer := newRetryer()
	for _, tc := range cases {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			assert.Equal(t, tc.retryable, retryer.IsErrorRetryable(newResponseError(tc.status)))
		})
	}
}

func TestWrapNotFound(t *testing.T) {
	cases := []struct {
		name         string
		in           error
		wantNotFound bool
	}{
		{
			name:         "nil_passes_through",
			in:           nil,
			wantNotFound: false,
		},
		{
			name:         "no_such_key_wraps_not_exist",
			in:           &s3types.NoSuchKey{Message: aws.String("key missing")},
			wantNotFound: true,
		},
		{
			// GetObject models only NoSuchKey and InvalidObjectState, so a read
			// against a missing bucket arrives unmodeled, carrying just the code.
			// This is the shape ReadCtx actually sees, and viperblock.LoadState
			// depends on it meaning "not exist".
			name:         "no_such_bucket_wraps_not_exist",
			in:           &smithy.GenericAPIError{Code: "NoSuchBucket", Message: "bucket missing"},
			wantNotFound: true,
		},
		{
			// Modeled errors report their code through ErrorCode() like any
			// other API error, so they match the same switch. Pins that, and
			// guards the day the SDK starts modeling NoSuchBucket on GetObject.
			name:         "no_such_bucket_typed_wraps_not_exist",
			in:           &s3types.NoSuchBucket{Message: aws.String("bucket missing")},
			wantNotFound: true,
		},
		{
			// A 404 whose body yields no code deserializes to the status text
			// as the code. Viperblock never calls HeadObject, so this — not the
			// modeled NotFound type — is how a bodyless 404 reaches ReadCtx.
			name:         "bodyless_404_wraps_not_exist",
			in:           &smithy.GenericAPIError{Code: "NotFound", Message: "404"},
			wantNotFound: true,
		},
		{
			// No typed error exists for NoSuchVersion, so it can only match via
			// the API error code switch.
			name:         "no_such_version_wraps_not_exist",
			in:           &smithy.GenericAPIError{Code: "NoSuchVersion", Message: "version missing"},
			wantNotFound: true,
		},
		{
			name:         "internal_error_stays_transient",
			in:           &smithy.GenericAPIError{Code: "InternalError", Message: "5xx"},
			wantNotFound: false,
		},
		{
			name:         "raw_network_error_stays_transient",
			in:           fmt.Errorf("connection refused"),
			wantNotFound: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := wrapNotFound(tc.in)
			if tc.in == nil {
				assert.NoError(t, got)
				return
			}
			assert.Error(t, got)
			if tc.wantNotFound {
				assert.ErrorIs(t, got, os.ErrNotExist,
					"want os.ErrNotExist for %v, got %v", tc.in, got)
			} else {
				assert.NotErrorIs(t, got, os.ErrNotExist,
					"unexpected os.ErrNotExist for %v", tc.in)
			}
		})
	}
}

// TestClassifyWriteErr pins that ONLY HTTP 507 classifies as types.ErrNoSpace.
// 503 is predastore's transient SlowDown (rate limit) and must pass through as
// an ordinary error, never out-of-space; every other status, or an error with
// no HTTP response attached, also passes through unchanged.
func TestClassifyWriteErr(t *testing.T) {
	cases := []struct {
		name        string
		in          error
		wantNoSpace bool
	}{
		{
			name:        "nil_passes_through",
			in:          nil,
			wantNoSpace: false,
		},
		{
			name:        "507_insufficient_storage_maps_to_no_space",
			in:          newResponseError(http.StatusInsufficientStorage),
			wantNoSpace: true,
		},
		{
			// 503 SlowDown is transient rate-limit backpressure, not a full
			// store — it must stay an ordinary (retryable) error so the
			// backendFull latch never trips on it.
			name:        "503_slowdown_stays_unclassified",
			in:          newResponseError(http.StatusServiceUnavailable),
			wantNoSpace: false,
		},
		{
			name:        "500_internal_error_stays_unclassified",
			in:          newResponseError(http.StatusInternalServerError),
			wantNoSpace: false,
		},
		{
			name:        "404_not_found_stays_unclassified",
			in:          newResponseError(http.StatusNotFound),
			wantNoSpace: false,
		},
		{
			// Must not accidentally satisfy errors.As for *smithyhttp.ResponseError.
			name:        "generic_api_error_without_response_stays_unclassified",
			in:          &smithy.GenericAPIError{Code: "InternalError", Message: "5xx"},
			wantNoSpace: false,
		},
		{
			name:        "raw_network_error_stays_unclassified",
			in:          fmt.Errorf("connection refused"),
			wantNoSpace: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyWriteErr(tc.in)
			if tc.in == nil {
				assert.NoError(t, got)
				return
			}
			assert.Error(t, got)
			if tc.wantNoSpace {
				assert.ErrorIs(t, got, types.ErrNoSpace,
					"want types.ErrNoSpace for %v, got %v", tc.in, got)
			} else {
				assert.NotErrorIs(t, got, types.ErrNoSpace,
					"unexpected types.ErrNoSpace for %v", tc.in)
			}
		})
	}
}

// TestClassifyWriteErrNilIsNoOp pins that a nil input yields a plain nil, not
// a wrapped "nil: nil"-shaped error.
func TestClassifyWriteErrNilIsNoOp(t *testing.T) {
	assert.NoError(t, classifyWriteErr(nil))
}

// TestClassifyWriteErrPreservesUnderlyingError pins that a classified error
// still unwraps to the original SDK error.
func TestClassifyWriteErrPreservesUnderlyingError(t *testing.T) {
	original := newResponseError(http.StatusInsufficientStorage)
	got := classifyWriteErr(original)

	assert.ErrorIs(t, got, types.ErrNoSpace)

	var respErr *smithyhttp.ResponseError
	if assert.ErrorAs(t, got, &respErr, "classified error should still unwrap to the original *smithyhttp.ResponseError") {
		assert.Equal(t, http.StatusInsufficientStorage, respErr.HTTPStatusCode())
	}
}

// ctxWithOperationName returns a context carrying operationName the same way
// the AWS SDK's RegisterServiceMetadata middleware sets it for a real request,
// so newPoolPressureMiddleware can be exercised without a full S3 client.
func ctxWithOperationName(t *testing.T, operationName string) context.Context {
	t.Helper()
	rsm := awsmiddleware.RegisterServiceMetadata{OperationName: operationName}
	var got context.Context
	_, _, err := rsm.HandleInitialize(context.Background(), middleware.InitializeInput{}, middleware.InitializeHandlerFunc(
		func(ctx context.Context, in middleware.InitializeInput) (middleware.InitializeOutput, middleware.Metadata, error) {
			got = ctx //nolint:fatcontext // test-only: capturing ctx past the closure is the point, we assert on it below
			return middleware.InitializeOutput{}, middleware.Metadata{}, nil
		}))
	require.NoError(t, err)
	return got
}

// fakeDeserializeHandler stands in for the rest of the SDK's deserialize
// chain so newPoolPressureMiddleware can be exercised in isolation.
type fakeDeserializeHandler struct {
	out middleware.DeserializeOutput
	err error
}

func (f fakeDeserializeHandler) HandleDeserialize(_ context.Context, _ middleware.DeserializeInput) (middleware.DeserializeOutput, middleware.Metadata, error) {
	return f.out, middleware.Metadata{}, f.err
}

// responseWithPressureHeader builds a *smithyhttp.Response carrying
// X-Predastore-Pool-Pressure set to headerValue, or no header when empty.
func responseWithPressureHeader(headerValue string) *smithyhttp.Response {
	header := http.Header{}
	if headerValue != "" {
		header.Set(poolPressureHeader, headerValue)
	}
	return &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusOK, Header: header}}
}

// TestNewWrongConfigTypeReturnsError pins that a backend type string that
// disagrees with its config value fails the one volume operation rather than
// taking the process down.
func TestNewWrongConfigTypeReturnsError(t *testing.T) {
	backend, err := New("not-an-s3-config")
	require.ErrorIs(t, err, types.ErrBackendConfig)
	assert.Nil(t, backend)
}

// TestSetConfigReturnsErrorOnWrongConfigType is the SetConfig counterpart:
// the method takes any, so a mismatch is only detectable at runtime and comes
// back as an error rather than panicking.
func TestSetConfigReturnsErrorOnWrongConfigType(t *testing.T) {
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket"})
	require.NoError(t, err)

	require.NotPanics(t, func() {
		err = backend.SetConfig("not-an-s3-config")
	})
	require.ErrorIs(t, err, types.ErrBackendConfig)

	require.NoError(t, backend.SetConfig(S3Config{VolumeName: "renamed", Bucket: "bucket"}))
	assert.Equal(t, "renamed", backend.config.VolumeName)
}

// TestPoolPressureMiddlewareSetsNearFullOnHeader pins that
// X-Predastore-Pool-Pressure: nearfull on a PutObject response sets NearFull().
func TestPoolPressureMiddlewareSetsNearFullOnHeader(t *testing.T) {
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket"})
	require.NoError(t, err)
	mw := backend.newPoolPressureMiddleware()

	ctx := ctxWithOperationName(t, putObjectOperationName)
	_, _, err = mw.HandleDeserialize(ctx, middleware.DeserializeInput{}, fakeDeserializeHandler{
		out: middleware.DeserializeOutput{RawResponse: responseWithPressureHeader(poolPressureNearFull)},
	})
	require.NoError(t, err)
	assert.True(t, backend.NearFull(), "nearfull header on a PutObject response must set NearFull")
}

// TestPoolPressureMiddlewareClearsNearFullWhenHeaderAbsent pins the
// self-clearing behavior the drain loop depends on.
func TestPoolPressureMiddlewareClearsNearFullWhenHeaderAbsent(t *testing.T) {
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket"})
	require.NoError(t, err)
	backend.backendNearFull.Store(true) // simulate a prior nearfull observation

	mw := backend.newPoolPressureMiddleware()
	ctx := ctxWithOperationName(t, putObjectOperationName)
	_, _, err = mw.HandleDeserialize(ctx, middleware.DeserializeInput{}, fakeDeserializeHandler{
		out: middleware.DeserializeOutput{RawResponse: responseWithPressureHeader("")},
	})
	require.NoError(t, err)
	assert.False(t, backend.NearFull(), "an absent header must clear a previously observed nearfull")
}

// TestPoolPressureMiddlewareIgnoresNonPutObjectOperations pins that a
// GET/List response never touches the flag.
func TestPoolPressureMiddlewareIgnoresNonPutObjectOperations(t *testing.T) {
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket"})
	require.NoError(t, err)
	backend.backendNearFull.Store(true)

	mw := backend.newPoolPressureMiddleware()
	ctx := ctxWithOperationName(t, "GetObject")
	_, _, err = mw.HandleDeserialize(ctx, middleware.DeserializeInput{}, fakeDeserializeHandler{
		// Even if a GetObject response somehow carried the header, it must
		// be ignored -- only PutObject responses carry pool-pressure meaning.
		out: middleware.DeserializeOutput{RawResponse: responseWithPressureHeader("")},
	})
	require.NoError(t, err)
	assert.True(t, backend.NearFull(), "a non-PutObject response must not modify NearFull")
}

// TestPoolPressureMiddlewareClearsOnFailedPutObject pins that a failed
// PutObject (507, no pool-pressure header) resolves to "not nearfull" and
// the underlying error passes through unchanged for classifyWriteErr.
func TestPoolPressureMiddlewareClearsOnFailedPutObject(t *testing.T) {
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket"})
	require.NoError(t, err)
	backend.backendNearFull.Store(true)

	mw := backend.newPoolPressureMiddleware()
	ctx := ctxWithOperationName(t, putObjectOperationName)
	wantErr := newResponseError(http.StatusInsufficientStorage)
	_, _, err = mw.HandleDeserialize(ctx, middleware.DeserializeInput{}, fakeDeserializeHandler{
		out: middleware.DeserializeOutput{RawResponse: responseWithPressureHeader("")},
		err: wantErr,
	})
	assert.Same(t, wantErr, err, "the middleware must pass the underlying error through unchanged")
	assert.False(t, backend.NearFull(), "a failed PutObject with no pool-pressure header must clear NearFull")
}

// roundTripFunc adapts a plain function to http.RoundTripper so tests can
// hand ReadCtx a canned response without a real network or predastore server.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// newTestBackend builds an S3 backend whose s3Client is wired to rt instead
// of a real network. It bypasses InitCtx (which issues a ListObjectsV2
// existence check the fake transport does not model) and constructs the SDK
// client directly, mirroring InitCtx's own s3.New call.
func newTestBackend(t *testing.T, rt http.RoundTripper) *Backend {
	t.Helper()
	backend, err := New(S3Config{VolumeName: "vol", Bucket: "bucket", Region: "us-east-1"})
	require.NoError(t, err)
	backend.config.s3Client = s3.New(s3.Options{
		BaseEndpoint: aws.String("https://s3.test"),
		UsePathStyle: true,
		Region:       "us-east-1",
		HTTPClient:   &http.Client{Transport: rt},
		Credentials:  credentials.NewStaticCredentialsProvider("ak", "sk", ""),
		Retryer:      newRetryer(),
	})
	return backend
}

func TestReadCtx_BadRequestIsNotRetried(t *testing.T) {
	var requests atomic.Int32
	backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests.Add(1)
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     http.Header{},
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Request:    req,
		}, nil
	}))

	_, err := backend.ReadCtx(context.Background(), types.FileTypeConfig, 0, 0, 0)
	require.Error(t, err)
	assert.ErrorIs(t, err, types.ErrBackendNonRetryable)
	assert.Equal(t, int32(1), requests.Load())
}

// TestReadCtx_FullObjectShortBodyIsRefused pins that a full-object GET
// (length == 0, the path VBState config.json reads use) whose body arrives
// shorter than the server's own Content-Length is surfaced as
// types.ErrShortRead rather than silently accepted as the whole object. This
// is the transport-side half of the config.json truncation that a single
// unretried recovery read used to misclassify as permanent corruption.
func TestReadCtx_FullObjectShortBodyIsRefused(t *testing.T) {
	full := []byte("this is the complete config.json body")
	short := full[:len(full)-10]

	backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := http.Header{}
		header.Set("Content-Length", strconv.Itoa(len(full)))
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     header,
			Body:       io.NopCloser(bytes.NewReader(short)),
			Request:    req,
		}, nil
	}))

	_, err := backend.ReadCtx(context.Background(), types.FileTypeConfig, 0, 0, 0)
	require.Error(t, err)
	assert.ErrorIs(t, err, types.ErrShortRead)
}

// TestReadCtx_FullObjectChunkedResponseSkipsGuard pins that a chunked
// response (no Content-Length header, so the SDK leaves ContentLength nil)
// still succeeds -- there is nothing to compare the body against, so the
// guard must not guess and must not reject a legitimate chunked read.
func TestReadCtx_FullObjectChunkedResponseSkipsGuard(t *testing.T) {
	full := []byte("this is the complete config.json body")

	backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{},
			Body:       io.NopCloser(bytes.NewReader(full)),
			Request:    req,
		}, nil
	}))

	got, err := backend.ReadCtx(context.Background(), types.FileTypeConfig, 0, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, full, got)
}

// TestReadCtx_FullObjectMatchingContentLengthSucceeds is the control case:
// a full-object body whose length matches Content-Length must not trip the
// new guard.
func TestReadCtx_FullObjectMatchingContentLengthSucceeds(t *testing.T) {
	full := []byte("this is the complete config.json body")

	backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		header := http.Header{}
		header.Set("Content-Length", strconv.Itoa(len(full)))
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     header,
			Body:       io.NopCloser(bytes.NewReader(full)),
			Request:    req,
		}, nil
	}))

	got, err := backend.ReadCtx(context.Background(), types.FileTypeConfig, 0, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, full, got)
}

func TestLatestMapHeadRequiresBoundedConfirmedResponse(t *testing.T) {
	const prefix = "vol/map/head."
	const head = prefix + "00000000000000000009.00000000000000000000"
	for _, tc := range []struct {
		name      string
		mode      string
		truncated bool
		key       string
		want      string
		wantError bool
	}{
		{name: "confirmed", mode: latestMapHeadMode, key: head, want: head},
		{name: "confirmed empty", mode: latestMapHeadMode},
		{name: "old gate", key: head, wantError: true},
		{name: "truncated", mode: latestMapHeadMode, key: head, truncated: true, wantError: true},
		{name: "wrong prefix", mode: latestMapHeadMode, key: "other/map/head.1", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				assert.Equal(t, latestMapHeadMode, req.Header.Get(mapHeadReadModeHeader))
				assert.Contains(t, req.Header.Get("Authorization"), "x-predastore-read-mode")
				assert.Equal(t, prefix, req.URL.Query().Get("prefix"))
				assert.Equal(t, "1", req.URL.Query().Get("max-keys"))

				body := fmt.Sprintf("<ListBucketResult><IsTruncated>%t</IsTruncated>", tc.truncated)
				if tc.key != "" {
					body += "<Contents><Key>" + tc.key + "</Key></Contents>"
				}
				body += "</ListBucketResult>"
				header := http.Header{}
				header.Set(mapHeadReadModeHeader, tc.mode)
				return &http.Response{
					StatusCode: http.StatusOK, Header: header,
					Body: io.NopCloser(bytes.NewBufferString(body)), Request: req,
				}, nil
			}))
			backend.config.Bucket = "predastore"
			got, err := backend.LatestMapHeadCtx(t.Context(), prefix)
			if tc.wantError {
				require.ErrorIs(t, err, types.ErrBackendNonRetryable)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestExternalBucketUsesNativeMapHeadListing(t *testing.T) {
	const prefix = "vol/map/head."
	var requests int
	backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		assert.Empty(t, req.Header.Get(mapHeadReadModeHeader))
		body := "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
		return &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{},
			Body: io.NopCloser(bytes.NewBufferString(body)), Request: req,
		}, nil
	}))
	_, err := backend.LatestMapHeadCtx(t.Context(), prefix)
	require.ErrorIs(t, err, types.ErrBackendNonRetryable)
	require.Zero(t, requests, "the Predastore extension stays off the external S3 wire")
	_, err = backend.ListObjectsCtx(t.Context(), prefix)
	require.NoError(t, err)
	require.Equal(t, 1, requests)
}

// A leader election answers the lookup with 503, which the engine waits out; a
// rejection the client can identify, such as 403, is marked non-retryable.
func TestLatestMapHeadClassifiesStatus(t *testing.T) {
	for _, tc := range []struct {
		status       int
		nonRetryable bool
	}{{http.StatusForbidden, true}, {http.StatusServiceUnavailable, false}} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			backend := newTestBackend(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: tc.status, Header: http.Header{},
					Body: io.NopCloser(bytes.NewReader(nil)), Request: req,
				}, nil
			}))
			backend.config.Bucket = "predastore"
			backend.config.s3Client = s3.New(backend.config.s3Client.Options(), func(o *s3.Options) {
				o.Retryer = aws.NopRetryer{}
			})
			_, err := backend.LatestMapHeadCtx(t.Context(), "vol/map/head.")
			require.Error(t, err)
			require.Equal(t, tc.nonRetryable, errors.Is(err, types.ErrBackendNonRetryable), "%v", err)
		})
	}
}
