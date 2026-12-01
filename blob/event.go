package blob

import (
	"context"

	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"

	"github.com/code-payments/flipcash2-server/model"
)

// UserEventPublisher is the write slice of the event domain the Finalizer
// needs to notify one user's streams: the user-keyed event bus. It is declared
// here, on the consumer side, because the event package imports chat, which
// imports blob, so blob cannot import event back. The event package's
// *event.Bus[*commonpb.UserId, *eventpb.Event] satisfies it directly, and is
// what the parent application passes.
type UserEventPublisher interface {
	OnEvent(userID *commonpb.UserId, e *eventpb.Event)
}

// publishBlobUpdate tells a blob's owner, on their user topic, that the blob
// reached a terminal state, as an eventpb.BlobUpdate carrying that one blob, so
// the uploading client learns of READY or REJECTED from its event stream
// instead of polling GetBlobs.
//
// terminal is the blob as the transition this finalize just committed left it:
// the record in hand with the new State and whatever the transition wrote (an
// image's derived metadata, a rejection). It is built from what the finalizer
// already holds rather than re-read, because a read straight after the write
// may be eventually consistent and still report PROCESSING. The wire Blob comes
// from toProtoBlob, the same path GetBlobs takes, so the event carries exactly
// what GetBlobs returns to the owner, with its own freshly minted download URL.
//
// Callers invoke it only from the write that made the transition (see
// Finalizer), so each terminal transition is announced once. It is
// best-effort: a payload that cannot be built (the download URL fails to mint)
// is logged and nothing is published, and nothing here ever fails or changes
// the outcome of finalization. The transition is already committed, and a
// retry would find the blob terminal and announce nothing, so there is no
// error worth returning. A client that misses the event this way, or through a
// dropped stream, reconciles with GetBlobs.
func (f *Finalizer) publishBlobUpdate(ctx context.Context, terminal *Blob) {
	if terminal.Owner == nil {
		// Every original has an owner; there is no one to tell otherwise.
		return
	}

	protoBlob, err := toProtoBlob(ctx, f.storage, terminal)
	if err != nil {
		f.log.Warn("Failed to build blob update event",
			zap.String("blob_id", IDString(terminal.ID)),
			zap.String("owner_id", model.UserIDString(terminal.Owner)),
			zap.Error(err),
		)
		return
	}

	f.events.OnEvent(terminal.Owner, &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_BlobUpdate{BlobUpdate: &eventpb.BlobUpdate{
			Blobs: &blobpb.BlobBatch{Blobs: []*blobpb.Blob{protoBlob}},
		}},
	})
}
