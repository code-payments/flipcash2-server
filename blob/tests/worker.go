package tests

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	moderationpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/moderation/v1"

	"github.com/code-payments/flipcash2-server/blob"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/moderation"
)

// putObjectFunc stores bytes directly into the upload store under a key, as if
// a client had finished uploading them. Like uploadFunc it is supplied by the
// caller so the suite depends only on the blob.ObjectStorage interface.
type putObjectFunc func(key string, data []byte)

// RunWorkerTests runs the shared blob.Worker test suite against the given
// metadata store. The object storage is always a fake injected by the caller
// (along with a direct put hook), matching RunServerTests.
func RunWorkerTests(
	t *testing.T,
	blobs blob.Store,
	storage blob.ObjectStorage,
	access blob.AccessStore,
	putObject putObjectFunc,
	teardown func(),
) {
	for _, tf := range []func(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc){
		testWorkerFinalizesUploadedBlob,
		testWorkerRejectsFlaggedBlob,
		testWorkerRetriesUntilBytesArrive,
		testWorkerExhaustedAttemptsRejectAsInternal,
		testWorkerSkipsClaimedWork,
		testWorkerProcessesBatchAcrossBlobs,
		testWorkerFinalizesEncryptedBlob,
		testWorkerReplayPublishesNothing,
		testWorkerResumedFinalizePublishesImage,
	} {
		tf(t, blobs, storage, access, putObject)
		teardown()
	}
}

// workerHarness is a worker over the suite's stores, with the pieces tests
// reach into to stage and observe work: the finalizer the worker drives, for
// calling it directly, and the events it published.
type workerHarness struct {
	worker    *blob.Worker
	finalizer *blob.Finalizer
	events    *recordingPublisher
	blobs     blob.Store
	storage   blob.ObjectStorage
	putObject putObjectFunc
}

func newWorkerHarness(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc, moderator moderation.Client, opts ...blob.WorkerOption) *workerHarness {
	return newWorkerHarnessForKind(t, blobs, storage, access, putObject, moderator, blob.ContentKindImage, opts...)
}

// newWorkerHarnessForKind is newWorkerHarness over the queue of the given
// content kind, for the suites of kinds other than images.
func newWorkerHarnessForKind(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc, moderator moderation.Client, kind blob.ContentKind, opts ...blob.WorkerOption) *workerHarness {
	log := zaptest.NewLogger(t)
	events := &recordingPublisher{}
	finalizer := blob.NewFinalizer(log, blobs, storage, moderator, access, events)
	return &workerHarness{
		worker:    blob.NewWorker(log, blobs, finalizer, kind, opts...),
		finalizer: finalizer,
		events:    events,
		blobs:     blobs,
		storage:   storage,
		putObject: putObject,
	}
}

// stageUpload reserves a pending original for the given bytes and, when
// uploaded is set, stores them as the client's finished upload.
func (h *workerHarness) stageUpload(t *testing.T, data []byte, uploaded bool) *blob.Blob {
	id := blob.MustGenerateID()
	key, err := blob.StorageKey(id, "image/png")
	require.NoError(t, err)

	record := &blob.Blob{
		ID:         id,
		Rendition:  blob.RenditionOriginal,
		Owner:      model.MustGenerateUserID(),
		State:      blob.StatePending,
		StorageKey: key,
		MimeType:   "image/png",
		SizeBytes:  uint64(len(data)),
	}
	require.NoError(t, h.blobs.CreatePending(context.Background(), record))
	if uploaded {
		h.putObject(key, data)
	}
	return record
}

// stageEncryptedUpload reserves a pending end-to-end encrypted blob for a DM,
// declared at the given size, and stores data as the client's finished upload.
func (h *workerHarness) stageEncryptedUpload(t *testing.T, data []byte, declaredSize uint64) *blob.Blob {
	id := blob.MustGenerateID()
	key, err := blob.EncryptedStorageKey(id)
	require.NoError(t, err)

	encryptedFor := blob.PrincipalForChat(&commonpb.ChatId{Value: bytes.Repeat([]byte{9}, 32)})
	record := &blob.Blob{
		ID:           id,
		Rendition:    blob.RenditionOriginal,
		Owner:        model.MustGenerateUserID(),
		EncryptedFor: &encryptedFor,
		State:        blob.StatePending,
		StorageKey:   key,
		MimeType:     blob.EncryptedMimeType,
		SizeBytes:    declaredSize,
	}
	require.NoError(t, h.blobs.CreatePending(context.Background(), record))
	h.putObject(key, data)
	return record
}

// mark queues the record for finalization, due immediately.
func (h *workerHarness) mark(t *testing.T, record *blob.Blob) {
	require.NoError(t, h.blobs.MarkForFinalization(context.Background(), record.ID, record.ContentKind(), time.Now()))
}

// state re-reads the record's committed state.
func (h *workerHarness) state(t *testing.T, record *blob.Blob) *blob.Blob {
	got, err := h.blobs.GetByID(context.Background(), record.ID)
	require.NoError(t, err)
	return got
}

// process runs one worker tick and asserts how many tasks it took on.
func (h *workerHarness) process(t *testing.T, expected int) {
	processed, err := h.worker.Process(context.Background())
	require.NoError(t, err)
	require.Equal(t, expected, processed)
}

func testWorkerFinalizesUploadedBlob(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	h := newWorkerHarness(t, blobs, storage, access, putObject, nil)
	record := h.stageUpload(t, makePNG(t, 100, 80), true)
	h.mark(t, record)

	h.process(t, 1)

	got := h.state(t, record)
	require.Equal(t, blob.StateReady, got.State)
	require.NotNil(t, got.Image)
	require.NotEmpty(t, got.Renditions)

	// The upload-store bytes are cleaned up once the blob is READY.
	_, err := storage.GetUploaded(context.Background(), record.StorageKey)
	require.ErrorIs(t, err, blob.ErrObjectNotFound)

	// The owner is told, once, with the blob as it is now servable: its derived
	// image metadata and a download URL. Its renditions, made READY on the way,
	// announce nothing.
	require.Len(t, h.events.published(), 1)
	update := h.events.requireBlobUpdate(t, record.Owner, record.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, update.Status)
	require.Nil(t, update.Rejection)
	requireImageMetadata(t, got, update)

	// The queue is drained.
	h.process(t, 0)
	require.Len(t, h.events.published(), 1)
}

func testWorkerRejectsFlaggedBlob(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	h := newWorkerHarness(t, blobs, storage, access, putObject, &fakeModerator{flagged: true, categories: []string{"general_nsfw"}})
	record := h.stageUpload(t, makePNG(t, 50, 50), true)
	h.mark(t, record)

	h.process(t, 1)

	got := h.state(t, record)
	require.Equal(t, blob.StateRejected, got.State)
	require.NotNil(t, got.Rejection)
	require.Equal(t, blob.RejectionReasonModeration, got.Rejection.Reason)
	require.Equal(t, moderationpb.FlaggedCategory_NSFW, got.Rejection.FlaggedCategory)

	// The owner is told, once, why, and gets no metadata for a blob that is not
	// servable.
	require.Len(t, h.events.published(), 1)
	update := h.events.requireBlobUpdate(t, record.Owner, record.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_REJECTED, update.Status)
	require.Nil(t, update.Metadata)
	require.NotNil(t, update.Rejection)
	require.Equal(t, blobpb.RejectionReason_REJECTION_REASON_MODERATION, update.Rejection.Reason)
	require.Equal(t, moderationpb.FlaggedCategory_NSFW, update.Rejection.FlaggedCategory)

	h.process(t, 0)
	require.Len(t, h.events.published(), 1)
}

func testWorkerRetriesUntilBytesArrive(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	// A vanishing backoff keeps the retried task immediately due, so the test
	// drives attempts with successive Process calls instead of sleeping.
	h := newWorkerHarness(t, blobs, storage, access, putObject, nil, blob.WithWorkerBackoff(time.Nanosecond, time.Nanosecond))
	data := makePNG(t, 40, 30)
	record := h.stageUpload(t, data, false)
	h.mark(t, record)

	// The bytes are missing, so the attempt fails and is rescheduled with its
	// attempt count bumped.
	h.process(t, 1)
	require.Equal(t, blob.StatePending, h.state(t, record).State)
	// A failed attempt reached no terminal state, so there is nothing to tell.
	require.Empty(t, h.events.published())

	due, err := blobs.GetDueForFinalization(context.Background(), blob.ContentKindImage, time.Now().Add(time.Second), 10)
	require.NoError(t, err)
	require.Len(t, due, 1)
	require.EqualValues(t, 1, due[0].Attempts)

	// Once the upload lands, the next attempt finalizes it, and that attempt
	// tells the owner.
	h.putObject(record.StorageKey, data)
	h.process(t, 1)
	got := h.state(t, record)
	require.Equal(t, blob.StateReady, got.State)
	require.Len(t, h.events.published(), 1)
	update := h.events.requireBlobUpdate(t, record.Owner, record.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, update.Status)
	requireImageMetadata(t, got, update)
}

func testWorkerExhaustedAttemptsRejectAsInternal(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	h := newWorkerHarness(t, blobs, storage, access, putObject, nil,
		blob.WithWorkerBackoff(time.Nanosecond, time.Nanosecond),
		blob.WithWorkerMaxAttempts(2),
	)
	record := h.stageUpload(t, makePNG(t, 40, 30), false) // bytes never arrive
	h.mark(t, record)

	// Two failed attempts burn the budget; the third tick fails the blob
	// terminally instead of retrying again.
	for range 2 {
		h.process(t, 1)
		require.Equal(t, blob.StatePending, h.state(t, record).State)
		require.Empty(t, h.events.published())
	}
	h.process(t, 1)

	got := h.state(t, record)
	require.Equal(t, blob.StateRejected, got.State)
	require.NotNil(t, got.Rejection)
	require.Equal(t, blob.RejectionReasonInternal, got.Rejection.Reason)

	// The terminal failure is the one write that tells the owner.
	require.Len(t, h.events.published(), 1)
	update := h.events.requireBlobUpdate(t, record.Owner, record.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_REJECTED, update.Status)
	require.Nil(t, update.Metadata)
	require.NotNil(t, update.Rejection)
	require.Equal(t, blobpb.RejectionReason_REJECTION_REASON_INTERNAL, update.Rejection.Reason)

	h.process(t, 0)
	require.Len(t, h.events.published(), 1)
}

func testWorkerSkipsClaimedWork(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	h := newWorkerHarness(t, blobs, storage, access, putObject, nil)
	record := h.stageUpload(t, makePNG(t, 40, 30), true)
	h.mark(t, record)

	// Another worker instance holds the claim; this one must leave the task
	// alone rather than duplicate the work.
	claimed, err := blobs.ClaimForFinalization(context.Background(), record.ID, time.Now(), time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.True(t, claimed)

	h.process(t, 0)
	require.Equal(t, blob.StatePending, h.state(t, record).State)
}

func testWorkerProcessesBatchAcrossBlobs(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	h := newWorkerHarness(t, blobs, storage, access, putObject, nil, blob.WithWorkerMaxConcurrency(2))
	records := make([]*blob.Blob, 0, 5)
	for range 5 {
		record := h.stageUpload(t, makePNG(t, 60, 40), true)
		h.mark(t, record)
		records = append(records, record)
	}

	h.process(t, 5)
	for _, record := range records {
		require.Equal(t, blob.StateReady, h.state(t, record).State)
	}
}

// testWorkerFinalizesEncryptedBlob drives an end-to-end encrypted blob through
// its own queue: the bytes are promoted without inspection or moderation (the
// moderator flags everything and is never asked), only their size is held to
// the declaration, READY comes with the DM's read grant, and the image worker
// never sees the work.
func testWorkerFinalizesEncryptedBlob(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	flagging := &fakeModerator{flagged: true}
	encrypted := newWorkerHarnessForKind(t, blobs, storage, access, putObject, flagging, blob.ContentKindEncrypted)
	images := newWorkerHarness(t, blobs, storage, access, putObject, flagging)
	ciphertext := []byte("nonce, ciphertext and tag — opaque to the server")

	ready := encrypted.stageEncryptedUpload(t, ciphertext, uint64(len(ciphertext)))
	encrypted.mark(t, ready)
	oversize := encrypted.stageEncryptedUpload(t, ciphertext, uint64(len(ciphertext))+1)
	encrypted.mark(t, oversize)

	// Partitioned by kind: the image worker finds nothing due.
	images.process(t, 0)

	encrypted.process(t, 2)
	got := encrypted.state(t, ready)
	require.Equal(t, blob.StateReady, got.State)
	require.Nil(t, got.Image)
	require.Empty(t, got.Renditions)
	require.Equal(t, *ready.EncryptedFor, *got.EncryptedFor)
	url, err := storage.SignDownloadURL(context.Background(), got.StorageKey)
	require.NoError(t, err)
	require.NotEmpty(t, url.GetUrl())
	granted, err := access.HasGrant(context.Background(), ready.ID, *ready.EncryptedFor, blob.PermissionRead)
	require.NoError(t, err)
	require.True(t, granted, "READY implies the DM is granted")

	got = encrypted.state(t, oversize)
	require.Equal(t, blob.StateRejected, got.State)
	require.NotNil(t, got.Rejection)
	require.Equal(t, blob.RejectionReasonTooLarge, got.Rejection.Reason)
	granted, err = access.HasGrant(context.Background(), oversize.ID, *oversize.EncryptedFor, blob.PermissionRead)
	require.NoError(t, err)
	require.False(t, granted, "a rejected blob is never granted")

	// Each owner is told once: the READY blob's metadata marks it encrypted and
	// describes the ciphertext, and the oversize one is rejected as too large.
	require.Len(t, encrypted.events.published(), 2)
	require.Empty(t, images.events.published())
	update := encrypted.events.requireBlobUpdate(t, ready.Owner, ready.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, update.Status)
	require.Nil(t, update.Rejection)
	require.NotNil(t, update.Metadata)
	require.NotNil(t, update.Metadata.GetEncrypted())
	require.Nil(t, update.Metadata.GetImage())
	require.Equal(t, blob.EncryptedMimeType, update.Metadata.MimeType)
	require.EqualValues(t, len(ciphertext), update.Metadata.SizeBytes)
	require.NotEmpty(t, update.Metadata.GetDownloadUrl().GetUrl())
	update = encrypted.events.requireBlobUpdate(t, oversize.Owner, oversize.ID)
	require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_REJECTED, update.Status)
	require.Nil(t, update.Metadata)
	require.Equal(t, blobpb.RejectionReason_REJECTION_REASON_TOO_LARGE, update.GetRejection().GetReason())

	// Both left the queue.
	encrypted.process(t, 0)
	require.Len(t, encrypted.events.published(), 2)
}

// testWorkerReplayPublishesNothing finalizes a blob, then replays finalization
// against it in every way a retry or a racing worker can: on the terminal
// record, and on stale pre-terminal copies that reach the READY write and the
// rejection write only to find the blob already terminal, and through the
// exhausted-attempts failure. Only the write that made the blob READY told the
// owner; every replay reports the committed READY and announces nothing.
func testWorkerReplayPublishesNothing(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	ctx := context.Background()

	t.Run("image", func(t *testing.T) {
		h := newWorkerHarness(t, blobs, storage, access, putObject, nil)
		data := makePNG(t, 30, 20)
		record := h.stageUpload(t, data, true) // the PENDING copy, kept stale
		h.mark(t, record)
		h.process(t, 1)
		require.Len(t, h.events.published(), 1)
		terminal := h.state(t, record)
		require.Equal(t, blob.StateReady, terminal.State)

		requireReady := func(status blobpb.BlobStatus, err error) {
			t.Helper()
			require.NoError(t, err)
			require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, status)
		}

		// The terminal record short-circuits.
		requireReady(h.finalizer.Finalize(ctx, terminal))

		// A copy from before READY reaches the READY write and loses it.
		stale := record.Clone()
		stale.State = blob.StateGeneratingRenditions
		stale.Image = terminal.Image
		requireReady(h.finalizer.Finalize(ctx, stale))

		// A copy from before the upload checkpoint, with the bytes back in the
		// upload store (READY cleaned them up), loses its first write.
		h.putObject(record.StorageKey, data)
		requireReady(h.finalizer.Finalize(ctx, record))

		// A copy whose bytes now break their declared size reaches the rejection
		// write and loses it, leaving the READY blob as it was.
		h.putObject(record.StorageKey, append(bytes.Clone(data), 0))
		stale = record.Clone()
		stale.State = blob.StateUploaded
		requireReady(h.finalizer.Finalize(ctx, stale))

		// Failing a blob that already finalized is a no-op too.
		require.NoError(t, h.finalizer.Fail(ctx, record.ID))

		require.Equal(t, blob.StateReady, h.state(t, record).State)
		require.Len(t, h.events.published(), 1)
	})

	t.Run("encrypted", func(t *testing.T) {
		h := newWorkerHarnessForKind(t, blobs, storage, access, putObject, nil, blob.ContentKindEncrypted)
		ciphertext := []byte("opaque ciphertext")
		record := h.stageEncryptedUpload(t, ciphertext, uint64(len(ciphertext)))
		h.mark(t, record)
		h.process(t, 1)
		require.Len(t, h.events.published(), 1)

		// A copy from before READY re-grants harmlessly and loses the READY write.
		stale := record.Clone()
		stale.State = blob.StatePromoted
		status, err := h.finalizer.Finalize(ctx, stale)
		require.NoError(t, err)
		require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, status)

		require.Equal(t, blob.StateReady, h.state(t, record).State)
		require.Len(t, h.events.published(), 1)
	})
}

// testWorkerResumedFinalizePublishesImage resumes a finalize past inspection,
// as a retry after a crash would, from each checkpoint after it. The run that
// makes the blob READY still tells the owner with the image metadata
// inspection persisted, including from the last checkpoint, where the run
// derives no metadata of its own.
func testWorkerResumedFinalizePublishesImage(t *testing.T, blobs blob.Store, storage blob.ObjectStorage, access blob.AccessStore, putObject putObjectFunc) {
	ctx := context.Background()
	for _, resumeAt := range []blob.State{blob.StateInspected, blob.StatePromoted, blob.StateGeneratingRenditions} {
		h := newWorkerHarness(t, blobs, storage, access, putObject, nil)
		data := makePNG(t, 36, 24)
		record := h.stageUpload(t, data, true)

		// Walk the blob to its checkpoint the way an earlier run would have, with
		// inspection persisting the derived metadata.
		inspection, err := blob.InspectImage(data)
		require.NoError(t, err)
		for _, state := range []blob.State{blob.StateUploaded, blob.StateInspected, blob.StatePromoted, blob.StateGeneratingRenditions} {
			if state > resumeAt {
				break
			}
			var image *blob.ImageMetadata
			if state == blob.StateInspected {
				image = inspection.Metadata
			}
			advanced, err := blobs.Advance(ctx, record.ID, state, image)
			require.NoError(t, err)
			require.True(t, advanced)
		}
		if resumeAt >= blob.StatePromoted {
			require.NoError(t, storage.CopyToOrigin(ctx, record.StorageKey, record.MimeType))
		}
		h.mark(t, record)

		h.process(t, 1)

		got := h.state(t, record)
		require.Equal(t, blob.StateReady, got.State, "resumed at %d", resumeAt)
		require.Len(t, h.events.published(), 1)
		update := h.events.requireBlobUpdate(t, record.Owner, record.ID)
		require.Equal(t, blobpb.BlobStatus_BLOB_STATUS_READY, update.Status)
		requireImageMetadata(t, got, update)
	}
}

// requireImageMetadata asserts that an announced READY image carries the
// servable metadata of the stored record: its declared type and size, a
// download URL, and its derived dimensions and blurhash.
func requireImageMetadata(t *testing.T, stored *blob.Blob, announced *blobpb.Blob) {
	t.Helper()
	require.NotNil(t, stored.Image)
	metadata := announced.GetMetadata()
	require.NotNil(t, metadata)
	require.Equal(t, stored.MimeType, metadata.MimeType)
	require.Equal(t, stored.SizeBytes, metadata.SizeBytes)
	require.NotEmpty(t, metadata.GetDownloadUrl().GetUrl())
	image := metadata.GetImage()
	require.NotNil(t, image)
	require.Equal(t, stored.Image.Width, image.Width)
	require.Equal(t, stored.Image.Height, image.Height)
	require.NotEmpty(t, image.Blurhash)
	require.Equal(t, stored.Image.Blurhash, image.Blurhash)
}
