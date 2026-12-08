package paymentrequest

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"

	"github.com/code-payments/flipcash2-server/chat"
)

// TestTextVerdict pins the text a chat takes, no text fitting any: a public
// group plaintext alone, and a private group or a DM text encrypted under its
// own scheme alone, so one's scheme is refused in the other, including a
// scheme the request's validation keeps from reaching the server.
func TestTextVerdict(t *testing.T) {
	plaintext := requestText{plaintext: &paymentrequestpb.PaymentRequestText{Title: "Dinner"}}
	encrypted := func(scheme paymentrequestpb.EncryptedPaymentRequestText_Scheme) requestText {
		return requestText{encrypted: &paymentrequestpb.EncryptedPaymentRequestText{Scheme: scheme}}
	}
	public := chat.SpeakerStanding{CanSpeak: true, Encryption: chat.EncryptionNone}
	private := chat.SpeakerStanding{CanSpeak: true, Encryption: chat.EncryptionRequired, Scheme: messagingpb.EncryptedContent_CHAT_KEY_XCHACHA20POLY1305}
	dm := chat.SpeakerStanding{CanSpeak: true, Encryption: chat.EncryptionRequired, Scheme: messagingpb.EncryptedContent_X25519_XCHACHA20POLY1305}

	for _, tc := range []struct {
		name    string
		speaker chat.SpeakerStanding
		text    requestText
		want    paymentrequestpb.CreatePaymentRequestResponse_Result
	}{
		{"public plaintext", public, plaintext, paymentrequestpb.CreatePaymentRequestResponse_OK},
		{"public encrypted", public, encrypted(paymentrequestpb.EncryptedPaymentRequestText_CHAT_KEY_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"private encrypted", private, encrypted(paymentrequestpb.EncryptedPaymentRequestText_CHAT_KEY_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_OK},
		{"private plaintext", private, plaintext, paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_REQUIRED},
		{"private wrong scheme", private, encrypted(paymentrequestpb.EncryptedPaymentRequestText_UNKNOWN), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"chat scheme with no request scheme", chat.SpeakerStanding{CanSpeak: true, Encryption: chat.EncryptionRequired}, encrypted(paymentrequestpb.EncryptedPaymentRequestText_CHAT_KEY_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"private dm scheme", private, encrypted(paymentrequestpb.EncryptedPaymentRequestText_X25519_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"dm encrypted", dm, encrypted(paymentrequestpb.EncryptedPaymentRequestText_X25519_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_OK},
		{"dm group scheme", dm, encrypted(paymentrequestpb.EncryptedPaymentRequestText_CHAT_KEY_XCHACHA20POLY1305), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"dm wrong scheme", dm, encrypted(paymentrequestpb.EncryptedPaymentRequestText_UNKNOWN), paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED},
		{"dm plaintext", dm, plaintext, paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_REQUIRED},
		// No text fits any chat.
		{"public no text", public, requestText{}, paymentrequestpb.CreatePaymentRequestResponse_OK},
		{"private no text", private, requestText{}, paymentrequestpb.CreatePaymentRequestResponse_OK},
		{"dm no text", dm, requestText{}, paymentrequestpb.CreatePaymentRequestResponse_OK},
	} {
		result, ok := textVerdict(tc.speaker, tc.text)
		require.Equal(t, tc.want, result, tc.name)
		require.Equal(t, tc.want == paymentrequestpb.CreatePaymentRequestResponse_OK, ok, tc.name)
	}
}

// TestPageToken pins a GetChatPaymentRequests token's layout: a group's is
// the 42 bytes it always was (version, section, 16-byte chat ID, sort time,
// request ID), so tokens already issued still parse; a DM's carries its
// 32-byte ID the same way; each round-trips for its own chat and section
// only, never for a chat of the other kind.
func TestPageToken(t *testing.T) {
	group := &commonpb.ChatId{Value: bytes.Repeat([]byte{1}, groupChatIDSize)}
	dm := &commonpb.ChatId{Value: bytes.Repeat([]byte{2}, dmChatIDSize)}
	cursor := &PageCursor{At: time.Unix(1_700_000_000, 123).UTC(), ID: bytes.Repeat([]byte{3}, IDSize)}

	groupToken := encodePageToken(group, SectionResolved, cursor)
	want := []byte{pageTokenVersion, byte(SectionResolved)}
	want = append(want, group.Value...)
	want = binary.BigEndian.AppendUint64(want, uint64(cursor.At.UnixNano()))
	want = append(want, cursor.ID...)
	require.Len(t, want, 42)
	require.Equal(t, want, groupToken.Value)

	dmToken := encodePageToken(dm, SectionResolved, cursor)
	require.Len(t, dmToken.Value, 2+dmChatIDSize+8+IDSize)
	require.Equal(t, dm.Value, dmToken.Value[2:2+dmChatIDSize])

	for _, tc := range []struct {
		chatID *commonpb.ChatId
		token  *commonpb.PagingToken
	}{{group, groupToken}, {dm, dmToken}} {
		got, ok := decodePageToken(tc.token, tc.chatID, SectionResolved)
		require.True(t, ok)
		require.True(t, cursor.At.Equal(got.At))
		require.Equal(t, cursor.ID, got.ID)

		_, ok = decodePageToken(tc.token, tc.chatID, SectionOpen)
		require.False(t, ok)
	}

	// Neither parses for the other kind of chat, nor for another chat of its
	// own kind.
	_, ok := decodePageToken(groupToken, dm, SectionResolved)
	require.False(t, ok)
	_, ok = decodePageToken(dmToken, group, SectionResolved)
	require.False(t, ok)
	_, ok = decodePageToken(dmToken, &commonpb.ChatId{Value: bytes.Repeat([]byte{4}, dmChatIDSize)}, SectionResolved)
	require.False(t, ok)
	_, ok = decodePageToken(&commonpb.PagingToken{Value: dmToken.Value[:len(dmToken.Value)-1]}, dm, SectionResolved)
	require.False(t, ok)
}
