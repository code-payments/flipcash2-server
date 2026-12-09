//go:build integration

package dynamodb

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/chat"
)

// expiryGuard is a chat.Store that, right after every RecordSend, deletes
// every expired item from the activity table, as DynamoDB TTL may at any
// moment. A test that records a send dated so far back that its record has
// already expired then fails on every run, not only when a sweep of DynamoDB
// Local lands between the write and the read that checks it.
type expiryGuard struct {
	chat.Store
	table string
}

// guardExpiry wraps s so that every RecordSend reaps table, the activity table
// s writes. Teardowns reset the unwrapped store.
func guardExpiry(s chat.Store, table string) chat.Store {
	return &expiryGuard{Store: s, table: table}
}

func (g *expiryGuard) RecordSend(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, sentAt time.Time) (bool, error) {
	recorded, err := g.Store.RecordSend(ctx, chatID, userID, sentAt)
	if err != nil {
		return recorded, err
	}
	if err := reapExpiredActivity(ctx, g.table); err != nil {
		return false, err
	}
	return recorded, nil
}

// reapExpiredActivity deletes every item in table whose expiry has passed. Each
// delete repeats the condition, so an item rewritten with a later expiry
// between the scan and the delete is kept, as it would be by TTL.
func reapExpiredActivity(ctx context.Context, table string) error {
	now := avInt(time.Now().Unix())
	pages := dynamodb.NewScanPaginator(testEnv.Client, &dynamodb.ScanInput{
		TableName:                 aws.String(table),
		FilterExpression:          aws.String("#exp <= :now"),
		ExpressionAttributeNames:  map[string]string{"#exp": attrExpiresAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{":now": now},
		ConsistentRead:            aws.Bool(true),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			_, err := testEnv.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName:                 aws.String(table),
				Key:                       map[string]types.AttributeValue{attrPK: item[attrPK], attrSK: item[attrSK]},
				ConditionExpression:       aws.String("#exp <= :now"),
				ExpressionAttributeNames:  map[string]string{"#exp": attrExpiresAt},
				ExpressionAttributeValues: map[string]types.AttributeValue{":now": now},
			})
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) && apiErr.ErrorCode() == "ConditionalCheckFailedException" {
				continue
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}
