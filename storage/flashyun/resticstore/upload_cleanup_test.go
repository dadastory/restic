package resticstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedLockWaitCancellationContentionAndRelease(t *testing.T) {
	store := initializedReaderStore(t, filepath.Join(t.TempDir(), "repository"))
	repo, _, unlock, err := store.openLockedRepository(t.Context(), true)
	require.NoError(t, err)
	release := sync.OnceFunc(unlock)
	defer func() { release(); _ = repo.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	_, _, err = lockRepository(ctx, repo, false, 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	waitCtx, stop := context.WithCancel(t.Context())
	defer stop()
	timer := time.AfterFunc(100*time.Millisecond, stop)
	defer timer.Stop()
	_, _, err = lockRepository(waitCtx, repo, false, 0)
	require.ErrorIs(t, err, context.Canceled)

	source := bytes.NewBufferString("content")
	_, err = store.AppendUpload(t.Context(), UploadAppendRequest{
		UploadID: "pending", ExpectedSize: 7, CheckpointBytes: 1 << 20,
		Source: source, Commit: acceptUpload,
	})
	require.ErrorIs(t, err, ErrRepositoryBusy)
	require.Nil(t, errors.Unwrap(err))
	require.Equal(t, "content", source.String())
	require.NotErrorIs(t, store.operationError("append", errors.New("repository is already locked")), ErrRepositoryBusy)

	// The owner releases during the native retry window.
	releaseTimer := time.AfterFunc(250*time.Millisecond, release)
	defer releaseTimer.Stop()
	unlockShared, lockedCtx, err := lockRepository(t.Context(), repo, false, 0)
	require.NoError(t, err)
	require.NoError(t, lockedCtx.Err())
	unlockShared()
	require.ErrorIs(t, lockedCtx.Err(), context.Canceled)
}

func TestCleanupUploadsYieldsToReaderAndPrunesOnReplay(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "repository")
	store := initializedReaderStore(t, root)
	payload := []byte("deduplicated data")
	heads := make(map[string]UploadCheckpoint)
	finals := make(map[string]SnapshotResult)
	for _, id := range []string{"published", "cancelled", "live"} {
		head, err := store.AppendUpload(ctx, UploadAppendRequest{
			UploadID: id, ExpectedSize: int64(len(payload)), CheckpointBytes: 1 << 20,
			Source: bytes.NewReader(payload), Commit: acceptUpload,
		})
		require.NoError(t, err)
		heads[id] = head
		final, err := store.FinalizeUpload(ctx, UploadFinalizeRequest{
			UploadID: id, SnapshotID: head.SnapshotID, ExpectedSize: head.Offset, IdempotencyKey: "publish-" + id,
		})
		require.NoError(t, err)
		finals[id] = final
	}
	// A second final for the published upload has no catalog reference.
	published := heads["published"]
	abandoned, err := store.FinalizeUpload(ctx, UploadFinalizeRequest{
		UploadID: "published", SnapshotID: published.SnapshotID, ExpectedSize: published.Offset, IdempotencyKey: "abandoned",
	})
	require.NoError(t, err)
	requests := []UploadCleanupRequest{
		{UploadID: "published", Checkpoints: true, Finals: true},
		{UploadID: "cancelled", Checkpoints: true, Finals: true, ProtectedSnapshotIDs: []string{
			strings.ToUpper(finals["published"].ID), heads["cancelled"].SnapshotID,
		}},
	}
	// A malformed later item must fail before the valid prefix can mutate roots.
	for _, invalid := range []UploadCleanupRequest{
		{UploadID: "cancelled", Finals: true, ProtectedSnapshotIDs: []string{"malformed"}},
		{UploadID: "published", Finals: true},
		{UploadID: "cancelled"},
		{UploadID: "", Checkpoints: true},
	} {
		require.Error(t, store.CleanupUploads(ctx, []UploadCleanupRequest{requests[0], invalid}))
	}

	reader, _, err := store.OpenUpload(ctx, "live", heads["live"].SnapshotID)
	require.NoError(t, err)
	err = store.CleanupUploads(ctx, requests)
	require.NoError(t, reader.Close())
	require.ErrorIs(t, err, ErrRepositoryBusy)
	require.Nil(t, errors.Unwrap(err))
	require.NotContains(t, err.Error(), "PID")
	assertUploadBytes(t, store, "published", heads["published"], payload)

	// Inject an invalid index to interrupt prune after snapshot deletion.
	brokenIndex := filepath.Join(root, "index", strings.Repeat("1", 64))
	require.NoError(t, os.WriteFile(brokenIndex, []byte("incomplete index"), 0o600))
	require.ErrorContains(t, store.CleanupUploads(ctx, requests), "load repository index for prune")
	require.NoError(t, os.Remove(brokenIndex))
	stats, err := store.Stats(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, stats.SnapshotCount)
	orphan := writeOrphanPack(t, root)
	require.NoError(t, store.CleanupUploads(ctx, requests))
	_, err = os.Stat(orphan)
	require.ErrorIs(t, err, os.ErrNotExist)
	for _, id := range []string{"published", "cancelled"} {
		_, _, err := store.OpenUpload(ctx, id, heads[id].SnapshotID)
		require.Error(t, err)
	}
	for _, id := range []string{finals["cancelled"].ID, abandoned.ID} {
		_, err := store.VerifySnapshotPayload(ctx, VerifySnapshotPayloadRequest{
			SnapshotID: id, ExpectedSize: int64(len(payload)),
		})
		require.Error(t, err)
	}
	for _, id := range []string{"published", "live"} {
		_, err = store.VerifySnapshotPayload(ctx, VerifySnapshotPayloadRequest{
			SnapshotID: finals[id].ID, ExpectedSize: int64(len(payload)), ExpectedChecksum: finals[id].Checksum,
		})
		require.NoError(t, err)
	}
	assertUploadBytes(t, store, "live", heads["live"], payload)
}
