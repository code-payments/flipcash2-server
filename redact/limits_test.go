package redact

import (
	"bytes"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
)

// limitsMessage wraps content in a message that passes validation on its own,
// so a validation failure of its redacted copy is the placeholder's.
func limitsMessage(content ...*messagingpb.Content) *messagingpb.Message {
	return &messagingpb.Message{
		MessageId:     messageID,
		SenderId:      &commonpb.UserId{Value: bytes.Repeat([]byte{6}, 16)},
		Content:       content,
		Ts:            timestamppb.Now(),
		EventSequence: 57,
	}
}

func limitsText(text string, previews ...*messagingpb.LinkPreview) *messagingpb.Content {
	return &messagingpb.Content{Type: &messagingpb.Content_Text{
		Text: &messagingpb.TextContent{Text: text, LinkPreviews: previews},
	}}
}

func limitsReply(text string) *messagingpb.Content {
	return &messagingpb.Content{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: &messagingpb.MessageId{Value: 7},
		Content:          []*messagingpb.Content{limitsText(text)},
	}}}
}

func limitsCaption(text string) *messagingpb.Content {
	media := mediaFixture().GetMedia()
	media.Items[0].Renditions[0].Blob.DownloadUrl.ExpiresAt = timestamppb.Now()
	media.Caption = &messagingpb.TextContent{Text: text}
	return &messagingpb.Content{Type: &messagingpb.Content_Media{Media: media}}
}

func limitsPreview(title, description string) *messagingpb.Content {
	return limitsText("see https://news.example/a", &messagingpb.LinkPreview{
		Url:         "https://news.example/a",
		Title:       title,
		Description: description,
	})
}

// joinRuns joins each count of copies of unit with sep.
func joinRuns(sep string, unit string, counts ...int) string {
	parts := make([]string, len(counts))
	for i, n := range counts {
		parts[i] = strings.Repeat(unit, n)
	}
	return strings.Join(parts, sep)
}

// redactedTexts is every text field of a redacted message, by where it sits,
// with whether the proto requires it to be nonempty.
type redactedText struct {
	field    string
	text     string
	required bool
}

func redactedTexts(m *messagingpb.Message) []redactedText {
	var out []redactedText
	var walk func(prefix string, cs []*messagingpb.Content)
	textContent := func(prefix string, t *messagingpb.TextContent) {
		out = append(out, redactedText{prefix + "text", t.GetText(), true})
		for _, p := range t.GetLinkPreviews() {
			out = append(out,
				redactedText{prefix + "preview title", p.GetTitle(), true},
				redactedText{prefix + "preview description", p.GetDescription(), false},
			)
		}
	}
	walk = func(prefix string, cs []*messagingpb.Content) {
		for _, c := range cs {
			switch {
			case c.GetText() != nil:
				textContent(prefix, c.GetText())
			case c.GetReply() != nil:
				walk(prefix+"reply ", c.GetReply().GetContent())
			case c.GetMedia().GetCaption() != nil:
				textContent(prefix+"caption ", c.GetMedia().GetCaption())
			}
		}
	}
	walk("", m.GetContent())
	return out
}

// requireRedactedWithinLimits redacts in and checks everything the proto and
// the redaction contract promise of the copy: it validates, its required text
// is nonempty and none of it is the original's, it is deterministic and its
// own redaction, and the original is untouched.
func requireRedactedWithinLimits(t *testing.T, in *messagingpb.Message) *messagingpb.Message {
	t.Helper()
	require.NoError(t, in.ValidateAll(), "the original must be valid")
	before := proto.Clone(in)

	out, err := Message(chatID, in)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, in), "original modified")
	require.NoError(t, out.ValidateAll())

	originals := redactedTexts(before.(*messagingpb.Message))
	got := redactedTexts(out)
	require.Len(t, got, len(originals))
	for i, f := range got {
		require.True(t, utf8.ValidString(f.text), f.field)
		if f.required {
			require.NotEmpty(t, f.text, f.field)
		}
		if originals[i].text != "" {
			require.NotEqual(t, originals[i].text, f.text, f.field)
		}
	}

	again, err := Message(chatID, in)
	require.NoError(t, err)
	require.True(t, proto.Equal(out, again), "deterministic")
	twice, err := Message(chatID, out)
	require.NoError(t, err)
	require.True(t, proto.Equal(out, twice), "a redacted copy is its own redaction")
	return out
}

// TestRedactedTextLimits pins that a redacted message validates whenever the
// original does: required text that displays nothing still gets a
// placeholder, and line breaks fit within each field's limit even at its
// last length bucket.
func TestRedactedTextLimits(t *testing.T) {
	han := []rune("你能再发一次地址吗")
	hanLine := func(n int) string {
		out := make([]rune, n)
		for i := range out {
			out[i] = han[i%len(han)]
		}
		return string(out)
	}
	for _, tc := range []struct {
		name    string
		content *messagingpb.Content
		check   func(t *testing.T, out *messagingpb.Message)
	}{
		// Text that displays nothing.
		{name: "text single space", content: limitsText(" ")},
		{name: "text whitespace and line breaks", content: limitsText(" \t\n \n")},
		{name: "text zero width characters", content: limitsText("​‍⁠")},
		{name: "text bidi mark", content: limitsText("‏")},
		{name: "text stray combining mark", content: limitsText("́")},
		// Text whose line breaks cross the last bucket.
		{name: "text 3500 letters on two lines", content: limitsText(joinRuns("\n", "a", 1750, 1750))},
		{name: "text two lines at the field limit", content: limitsText(joinRuns("\n", "b", 2047, 2048))},
		{name: "text blank lines at the last bucket", content: limitsText(joinRuns("\n\n\n\n\n\n\n\n\n", "c", 2000, 1500))},
		{name: "text many lines at the last bucket", content: limitsText(joinRuns("\n", "d", 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90, 90))},
		{name: "text one line at the field limit", content: limitsText(strings.Repeat("e", 4096))},
		// Unicode at the last bucket.
		{name: "text han on two lines", content: limitsText(hanLine(1700) + "\n\n" + hanLine(1700))},
		{name: "text arabic on two lines", content: limitsText(joinRuns("\n", "مرحبا ", 300, 300))},
		{name: "text accented latin with emoji", content: limitsText(joinRuns("\n", "Ünïcödé ", 220, 220) + " 👍👍")},
		{name: "text emoji only on lines", content: limitsText("😂\n\n\n👍\n🔥")},
		// Replies, captions and previews.
		{name: "reply body single space", content: limitsReply(" ")},
		{name: "reply body 3500 letters on two lines", content: limitsReply(joinRuns("\n", "f", 1750, 1750))},
		{name: "caption zero width", content: limitsCaption("​")},
		{name: "caption 3500 letters on two lines", content: limitsCaption(joinRuns("\n", "g", 1750, 1750))},
		{name: "preview title combining mark", content: limitsPreview("́", "")},
		{name: "preview title at its limit", content: limitsPreview(strings.Repeat("h", 256), "")},
		{name: "preview title two lines at its limit", content: limitsPreview(joinRuns("\n", "i", 128, 127), "")},
		{name: "preview description blank lines at its limit", content: limitsPreview("A title", joinRuns("\n\n", "j", 300, 200))},
		{
			name:    "preview description invisible",
			content: limitsPreview("A title", " ​"),
			check: func(t *testing.T, out *messagingpb.Message) {
				// An optional field that displays nothing stays absent.
				assert.Empty(t, out.Content[0].GetText().GetLinkPreviews()[0].GetDescription())
			},
		},
		{
			name:    "preview description absent",
			content: limitsPreview("A title", ""),
			check: func(t *testing.T, out *messagingpb.Message) {
				assert.Empty(t, out.Content[0].GetText().GetLinkPreviews()[0].GetDescription())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := requireRedactedWithinLimits(t, limitsMessage(tc.content))
			if tc.check != nil {
				tc.check(t, out)
			}
		})
	}
}

// TestRedactedTextLimits_Property draws texts of every script, line
// structure and invisible padding, sized near each field's limit, and checks
// the same guarantees as TestRedactedTextLimits on each.
func TestRedactedTextLimits_Property(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	pools := [][]rune{
		[]rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"),
		[]rune("ÄÖÜäöüéèçñ"),
		[]rune("абвгдежзий"),
		[]rune("مرحباسلام"),
		[]rune("שלוםאבג"),
		[]rune("你能再发一次地址吗"),
		[]rune("もう一度住所"),
		[]rune("주소를다시"),
		[]rune("ส่งที่อยู่"),
		[]rune("क्या आप"),
		[]rune("😂👍🔥❤🍇"),
		[]rune(" \t"),
		[]rune("​‍‏́️"),
	}
	draw := func(limit int) string {
		// A size anywhere up to the limit, often right at it.
		size := limit - rng.IntN(64)
		if rng.IntN(3) == 0 {
			size = 1 + rng.IntN(limit)
		}
		size = max(size, 1)
		chosen := []([]rune){pools[rng.IntN(len(pools))], pools[rng.IntN(len(pools))]}
		breakEvery := 0
		if rng.IntN(4) > 0 {
			breakEvery = 1 + rng.IntN(size)
		}
		out := make([]rune, 0, size)
		for len(out) < size {
			if breakEvery > 0 && len(out) > 0 && rng.IntN(breakEvery) == 0 {
				out = append(out, '\n')
				for rng.IntN(3) == 0 && len(out) < size {
					out = append(out, '\n')
				}
				continue
			}
			pool := chosen[rng.IntN(len(chosen))]
			out = append(out, pool[rng.IntN(len(pool))])
		}
		return string(out[:size])
	}
	for i := range 300 {
		var c *messagingpb.Content
		switch i % 5 {
		case 0:
			c = limitsText(draw(4096))
		case 1:
			c = limitsReply(draw(4096))
		case 2:
			c = limitsCaption(draw(4096))
		case 3:
			c = limitsPreview(draw(256), draw(512))
		case 4:
			c = limitsPreview(draw(256), "")
		}
		requireRedactedWithinLimits(t, limitsMessage(c))
	}
}
