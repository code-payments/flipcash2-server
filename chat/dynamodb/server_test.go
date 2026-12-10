//go:build integration

package dynamodb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/chat/tests"
)

const (
	serverChatsTable          = "chats_server_test"
	serverDmInboxTable        = "dm_inbox_server_test"
	serverGroupMembersTable   = "group_members_server_test"
	serverUserStateTable      = "chat_user_state_server_test"
	serverActivityTable       = "chat_activity_server_test"
	serverKeyEnvelopesTable   = "chat_key_envelopes_server_test"
	serverLobbiesTable        = "chat_lobbies_server_test"
	serverFeaturedGroupsTable = "chat_featured_groups_server_test"
	serverHoldingsTable       = "chat_holdings_server_test"
	serverInvitesTable        = "chat_invites_server_test"
	serverPinsTable           = "chat_pins_server_test"
)

func TestChat_DynamoDBServer(t *testing.T) {
	require.NoError(t, CreateTables(context.Background(), testEnv.Client, serverChatsTable, serverDmInboxTable, serverGroupMembersTable, serverUserStateTable, serverActivityTable, serverKeyEnvelopesTable, serverLobbiesTable, serverFeaturedGroupsTable, serverHoldingsTable, serverInvitesTable, serverPinsTable))

	testStore := NewInDynamoDB(testEnv.Client, serverChatsTable, serverDmInboxTable, serverGroupMembersTable, serverUserStateTable, serverActivityTable, serverKeyEnvelopesTable, serverLobbiesTable, serverFeaturedGroupsTable, serverHoldingsTable, serverInvitesTable, serverPinsTable, []*commonpb.UserId{tests.TeamUserID})
	teardown := func() {
		testStore.(*store).reset()
	}
	// The suite's store reaps expired activity records after each RecordSend;
	// the teardown resets the unwrapped one.
	tests.RunServerTests(t, guardExpiry(testStore, serverActivityTable), teardown)
}
