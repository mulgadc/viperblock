package s3

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conditionalServer keeps the keys it was sent and refuses a PUT carrying
// If-None-Match: * on a key it holds, as predastore does.
func conditionalServer(t *testing.T) (*httptest.Server, func() []http.Header) {
	t.Helper()
	var mu sync.Mutex
	keys := map[string]bool{}
	var headers []http.Header
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>`))
			return
		}
		_, _ = io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		headers = append(headers, r.Header.Clone())
		if r.Header.Get("If-None-Match") == "*" && keys[r.URL.Path] {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`))
			return
		}
		keys[r.URL.Path] = true
		w.Header().Set("ETag", `"0123456789abcdef0000000000000004"`)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []http.Header {
		mu.Lock()
		defer mu.Unlock()
		return append([]http.Header(nil), headers...)
	}
}

// TestCreateChunkRefusesAnExistingKey: a create-only chunk write carries
// If-None-Match: * and the EBS opt-in, and a key that exists returns
// ErrObjectExists. An ordinary chunk write stays unconditional.
func TestCreateChunkRefusesAnExistingKey(t *testing.T) {
	srv, sent := conditionalServer(t)
	backend, err := New(S3Config{
		VolumeName: "vol-createonly000", Bucket: "bucket", Region: "us-east-1",
		AccessKey: "create-access", SecretKey: "create-secret",
		Host: srv.URL, HTTPClient: srv.Client(),
	})
	require.NoError(t, err)
	require.NoError(t, backend.InitCtx(context.Background()))

	ctx := context.Background()
	headers := []byte("VBCHUNK\x00\x01\x02")
	data := bytes.Repeat([]byte{9}, 8192)
	require.NoError(t, backend.CreateChunkCtx(ctx, 7, &headers, &data))
	require.ErrorIs(t, backend.CreateChunkCtx(ctx, 7, &headers, &data), types.ErrObjectExists)
	require.NoError(t, backend.WriteCtx(ctx, types.FileTypeChunk, 7, &headers, &data), "an unconditional write replaces the key")

	got := sent()
	require.Len(t, got, 3)
	for _, h := range got[:2] {
		assert.Equal(t, "*", h.Get("If-None-Match"))
		assert.Equal(t, "true", h.Get("X-Spinifex-Ebs"))
	}
	assert.Empty(t, got[2].Get("If-None-Match"))
}
