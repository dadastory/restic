package rclonefs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProbeAbsenceMustPrecedeCleanupAcknowledgement(t *testing.T) {
	root := t.TempDir()
	var name string
	var acknowledged bool
	stages := ProbeSnapshotObserved(t.Context(), "", ProviderSnapshot{Backend: "local", Root: root}, time.Second, func(stage ProbeStage) error {
		if stage.Started && stage.Code == "absence" {
			require.False(t, acknowledged)
			require.NoError(t, os.WriteFile(filepath.Join(root, "data", name[:2], name), []byte("still here"), 0o600))
		}
		return nil
	}, func(o ProbeObject) error {
		name = o.Name
		if !o.Present {
			acknowledged = true
		}
		return nil
	})
	last := stages[len(stages)-1]
	require.Equal(t, "absence", last.Code)
	require.ErrorIs(t, last.Err, ErrProbeDeleteNotConfirmed)
	require.False(t, acknowledged)
}

func TestProbeDoesNotIgnoreCancellationDuringConstruction(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stages := ProbeSnapshotObserved(ctx, "", ProviderSnapshot{Backend: "local", Root: t.TempDir()}, time.Second, func(stage ProbeStage) error {
		if !stage.Started && stage.Code == "construct" {
			cancel()
		}
		return nil
	}, nil)
	require.ErrorIs(t, stages[len(stages)-1].Err, context.Canceled)
}

func TestProbeConnectivityOnlyListsIsolatedPrefix(t *testing.T) {
	for _, authorized := range []bool{true, false} {
		var lists atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodGet:
				if r.URL.Query().Get("prefix") != "test/probe-id/" {
					t.Errorf("unexpected prefix: %q", r.URL.Query().Get("prefix"))
				}
				lists.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				if !authorized {
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
					return
				}
				_, _ = io.WriteString(w, "<ListBucketResult><Name>probe-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>")
			default:
				t.Errorf("unexpected method: %s", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err := ProbeConnectivity(ctx, ProviderSnapshot{Backend: "s3", Root: "probe-bucket/test/probe-id", Options: map[string]string{
			"provider": "Other", "endpoint": server.URL, "force_path_style": "true", "access_key_id": "fixture", "secret_access_key": "fixture",
		}})
		cancel()
		server.Close()
		require.Positive(t, lists.Load())
		if authorized {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
}

func TestProbeNeverCreatesMissingS3Bucket(t *testing.T) {
	var creates atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && (r.URL.Path == "/probe-bucket" || r.URL.Path == "/probe-bucket/") {
			creates.Add(1)
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "<Error><Code>NoSuchBucket</Code></Error>")
	}))
	defer server.Close()
	snapshot := ProviderSnapshot{Backend: "s3", Root: "probe-bucket/test/probe-id", Options: map[string]string{
		"provider": "Other", "endpoint": server.URL, "force_path_style": "true", "access_key_id": "fixture", "secret_access_key": "fixture", "no_check_bucket": "false",
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stages := ProbeSnapshot(ctx, "", snapshot)
	require.Error(t, stages[len(stages)-1].Err)
	require.Zero(t, creates.Load())
	require.Equal(t, "false", snapshot.Options["no_check_bucket"])
}
