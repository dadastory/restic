package rclonefs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"time"

	"github.com/rclone/rclone/fs/fserrors"
	"github.com/restic/restic/internal/backend"
)

var (
	ErrProbeChecksumMismatch   = errors.New("repository probe content mismatch")
	ErrProbeDeleteNotConfirmed = errors.New("repository probe object still exists")
)

// ProbeConnectivity lists only the isolated, random run prefix. Object stores
// must be reachable and authorize listing. On hierarchical filesystems the
// uncreated run directory is expected to be absent.
func ProbeConnectivity(ctx context.Context, snapshot ProviderSnapshot) error {
	storage, err := Open(ctx, snapshot, false, 1)
	if err != nil {
		return err
	}
	defer func() { _ = storage.Close() }()
	_, err = storage.filesystem.List(ctx, "")
	if !storage.filesystem.Features().BucketBased && storage.IsNotExist(err) {
		return nil
	}
	return err
}

type ProbeStage struct {
	Code      string
	Duration  time.Duration
	Err       error
	Started   bool
	Retryable bool
}

type ProbeObserver func(ProbeStage) error

type ProbeObject struct {
	Name    string
	Present bool
}

type ProbeObjectObserver func(ProbeObject) error

// ProbeSnapshot exercises the same adapter contract used by Restic against a
// unique repository root. It never invokes an rclone command or config file.
func ProbeSnapshot(ctx context.Context, identity string, snapshot ProviderSnapshot) []ProbeStage {
	return ProbeSnapshotObserved(ctx, identity, snapshot, 30*time.Second, nil, nil)
}

// ProbeSnapshotObserved emits a started and terminal event for each operation
// so the control plane can persist an ordered, live stage state machine.
func ProbeSnapshotObserved(ctx context.Context, identity string, snapshot ProviderSnapshot, stageTimeout time.Duration, observer ProbeObserver, objectObserver ProbeObjectObserver) []ProbeStage {
	stages := make([]ProbeStage, 0, 6)
	var storage *Backend
	run := func(code string, operation func(context.Context) error) bool {
		if observer != nil {
			if err := observer(ProbeStage{Code: code, Started: true}); err != nil {
				stages = append(stages, ProbeStage{Code: code, Err: err})
				return false
			}
		}
		started := time.Now()
		stageCtx := ctx
		cancelStage := func() {}
		if stageTimeout > 0 {
			stageCtx, cancelStage = context.WithTimeout(ctx, stageTimeout)
		}
		err := stageCtx.Err()
		if err == nil {
			err = operation(stageCtx)
			if err == nil {
				err = stageCtx.Err()
			}
		}
		cancelStage()
		stage := ProbeStage{Code: code, Duration: time.Since(started), Err: err, Retryable: retryableProbeError(err)}
		if observer != nil {
			if observerErr := observer(stage); observerErr != nil {
				stage.Err = observerErr
			}
		}
		stages = append(stages, stage)
		return stage.Err == nil
	}
	defer func() {
		if storage != nil {
			_ = storage.Close()
		}
	}()
	if !run("construct", func(stageCtx context.Context) error {
		// rclone may otherwise try to create a missing bucket on Put. The
		// probe owns its canary only, never the bucket or provider options.
		options := make(map[string]string, len(snapshot.Options)+1)
		maps.Copy(options, snapshot.Options)
		switch snapshot.Backend {
		case "s3", "gcs":
			options["no_check_bucket"] = "true"
		case "azureblob":
			options["no_check_container"] = "true"
		}
		snapshot.Options = options
		var err error
		storage, err = Acquire(stageCtx, identity, snapshot, false, 2)
		if err == nil && snapshot.Backend == "b2" {
			// B2 has no no_check_bucket option. A successful listing marks
			// this bucket as present in the client used for Put.
			_, err = storage.filesystem.List(stageCtx, "")
		}
		return err
	}) {
		return stages
	}

	payload := make([]byte, 64<<10)
	if _, err := rand.Read(payload); err != nil {
		_ = run("write", func(context.Context) error { return err })
		return stages
	}
	payloadDigest := sha256.Sum256(payload)
	handle := backend.Handle{Type: backend.PackFile, Name: hex.EncodeToString(payloadDigest[:])}
	cleanupPending := false
	defer func() {
		if !cleanupPending {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err := storage.Remove(cleanupCtx, handle)
		if (err == nil || storage.IsNotExist(err)) && confirmProbeAbsence(cleanupCtx, storage, handle) == nil {
			if objectObserver != nil {
				_ = objectObserver(ProbeObject{Name: handle.Name})
			}
		}
	}()
	if !run("write", func(stageCtx context.Context) error {
		if objectObserver != nil {
			if err := objectObserver(ProbeObject{Name: handle.Name, Present: true}); err != nil {
				return err
			}
		}
		cleanupPending = true
		return storage.Save(stageCtx, handle, backend.NewByteReader(payload, nil))
	}) {
		return stages
	}
	if !run("range", func(stageCtx context.Context) error {
		return storage.Load(stageCtx, handle, 4096, 1024, func(reader io.Reader) error {
			actual, err := io.ReadAll(reader)
			if err != nil {
				return err
			}
			if sha256.Sum256(actual) != sha256.Sum256(payload[1024:5120]) {
				return ErrProbeChecksumMismatch
			}
			return nil
		})
	}) {
		return stages
	}
	if !run("checksum", func(stageCtx context.Context) error {
		var actual []byte
		err := storage.Load(stageCtx, handle, 0, 0, func(reader io.Reader) error {
			var readErr error
			actual, readErr = io.ReadAll(reader)
			return readErr
		})
		if err != nil {
			return err
		}
		if sha256.Sum256(actual) != sha256.Sum256(payload) {
			return ErrProbeChecksumMismatch
		}
		return nil
	}) {
		return stages
	}
	// Once deletion starts, only a confirmed absence can discharge the
	// recorded debt. Do not blindly remove a reappearing object on exit.
	cleanupPending = false
	if !run("delete", func(stageCtx context.Context) error {
		return storage.Remove(stageCtx, handle)
	}) {
		return stages
	}
	run("absence", func(stageCtx context.Context) error {
		if err := confirmProbeAbsence(stageCtx, storage, handle); err != nil {
			return err
		}
		if objectObserver != nil {
			return objectObserver(ProbeObject{Name: handle.Name})
		}
		return nil
	})
	return stages
}

func retryableProbeError(err error) bool {
	return err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || fserrors.IsRetryError(err) || fserrors.ShouldRetry(err))
}

// CleanupProbeObject removes exactly one encrypted probe locator after a
// process restart. The locator is a Restic pack name, never a provider path.
func CleanupProbeObject(ctx context.Context, snapshot ProviderSnapshot, name string) error {
	decoded, err := hex.DecodeString(name)
	if err != nil || len(decoded) != sha256.Size {
		return errors.New("invalid repository probe object")
	}
	storage, err := Open(ctx, snapshot, false, 1)
	if err != nil {
		return err
	}
	defer func() { _ = storage.Close() }()
	handle := backend.Handle{Type: backend.PackFile, Name: name}
	if err := storage.Remove(ctx, handle); err != nil && !storage.IsNotExist(err) {
		return err
	}
	return confirmProbeAbsence(ctx, storage, handle)
}

func confirmProbeAbsence(ctx context.Context, storage *Backend, handle backend.Handle) error {
	_, err := storage.Stat(ctx, handle)
	if storage.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrProbeDeleteNotConfirmed
}
