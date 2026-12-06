//go:build integration

package dynamodb

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	"github.com/code-payments/flipcash2-server/model"
)

// TestMessaging_DynamoDBStore_PutMessages_MarkerOutlivesOldTimestamp pins that
// a send's idempotency marker is dated from the store's clock, by the attempt
// that writes it, never from the message's Timestamp (see cmidTTL). DynamoDB
// TTL may delete an item at any moment once its expiry has passed, so between
// the sends and their replays the test deletes every expired item itself
// rather than waiting on a reaper: a marker dated from a timestamp older than
// cmidTTL, such as the shared suite's, would be gone, and its replay written
// as a second message.
func TestMessaging_DynamoDBStore_PutMessages_MarkerOutlivesOldTimestamp(t *testing.T) {
	ctx := context.Background()
	s := newLayoutStore(t)
	defer s.reset()

	chatID := randomChatID(t)
	sender := model.MustGenerateUserID()
	ids := layoutClientIDs(t, 4)
	old := time.Unix(1_700_000_000, 0).UTC() // the shared suite's epoch (tests.at)

	sentAt := time.Now()

	// ids[0] is written by a send's first attempt.
	first, created, err := s.PutMessage(ctx, chatID, sender, nil, old, ids[0], true)
	require.NoError(t, err)
	require.True(t, created)

	// ids[1] is written by a retried attempt: before its first attempt's
	// transaction, a send of ids[2] takes the chat's counter.
	s.beforeSendWrite = func() {
		s.beforeSendWrite = nil
		_, created, err := s.PutMessage(ctx, chatID, sender, nil, old, ids[2], true)
		require.NoError(t, err)
		require.True(t, created)
	}
	retried, created, err := s.PutMessage(ctx, chatID, sender, nil, old, ids[1], true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(1), first.ID.Value)
	require.Equal(t, uint64(3), retried.ID.Value)

	// Every marker lives cmidTTL past the send that wrote it.
	for _, id := range ids[:3] {
		require.GreaterOrEqual(t, markerExpiresAt(t, chatID, id), sentAt.Add(cmidTTL).Unix())
	}

	reapExpired(t)

	// Each replay is answered with the message its first send wrote.
	for _, sent := range []struct {
		id  *messagingpb.ClientMessageId
		msg uint64
	}{{ids[0], 1}, {ids[1], 3}, {ids[2], 2}} {
		replayed, created, err := s.PutMessage(ctx, chatID, sender, nil, old, sent.id, true)
		require.NoError(t, err)
		require.False(t, created)
		require.Equal(t, sent.msg, replayed.ID.Value)
	}

	// And the replays minted no IDs: the next send takes the one after them.
	next, created, err := s.PutMessage(ctx, chatID, sender, nil, old, ids[3], true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(4), next.ID.Value)
}

// markerExpiresAt reads the TTL expiry, in epoch seconds, of the idempotency
// marker for a client message ID.
func markerExpiresAt(t *testing.T, chatID *commonpb.ChatId, id *messagingpb.ClientMessageId) int64 {
	out, err := testEnv.Client.GetItem(context.Background(), &dynamodb.GetItemInput{
		TableName:      aws.String(messagesTable),
		Key:            markerKey(chatID, id),
		ConsistentRead: aws.Bool(true),
	})
	require.NoError(t, err)
	require.NotNil(t, out.Item, "no marker")
	n, ok := out.Item[attrExpiresAt].(*types.AttributeValueMemberN)
	require.True(t, ok, "marker has no expiry")
	expiresAt, err := strconv.ParseInt(n.Value, 10, 64)
	require.NoError(t, err)
	return expiresAt
}

// reapExpired does what DynamoDB TTL may do at any moment: it deletes every
// item in the messages table whose expiry has passed.
func reapExpired(t *testing.T) {
	ctx := context.Background()
	now := avN(uint64(time.Now().Unix()))
	pages := dynamodb.NewScanPaginator(testEnv.Client, &dynamodb.ScanInput{
		TableName:                 aws.String(messagesTable),
		FilterExpression:          aws.String("#exp <= :now"),
		ExpressionAttributeNames:  map[string]string{"#exp": attrExpiresAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{":now": now},
		ConsistentRead:            aws.Bool(true),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		require.NoError(t, err)
		for _, item := range page.Items {
			_, err := testEnv.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName:                 aws.String(messagesTable),
				Key:                       map[string]types.AttributeValue{attrPK: item[attrPK], attrSK: item[attrSK]},
				ConditionExpression:       aws.String("#exp <= :now"),
				ExpressionAttributeNames:  map[string]string{"#exp": attrExpiresAt},
				ExpressionAttributeValues: map[string]types.AttributeValue{":now": now},
			})
			require.NoError(t, err)
		}
	}
}
