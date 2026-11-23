package connector

import (
	"context"
	"reflect"
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

// TestFindXMPPURIs covers the pure URI scanner: contacts are linked, rooms/occupants/services are not.
func TestFindXMPPURIs(t *testing.T) {
	cases := []struct {
		text string
		want []xmppURIMatch
	}{
		{"ask xmpp:Bob@Example.com.", []xmppURIMatch{{4, 24, "bob@example.com"}}},
		{"<xmpp:+15551234567@cheogram.com> hi", []xmppURIMatch{{1, 31, "+15551234567@cheogram.com"}}},
		{"(xmpp:a@b.org?message;body=hi)", []xmppURIMatch{{1, 29, "a@b.org"}}},
		{"xmpp:a@b.org?roster", []xmppURIMatch{{0, 19, "a@b.org"}}},
		{"xmpp:a%40x@b.org", nil}, // escaped @ makes an invalid localpart
		{"xmpp:room@conference.b.org", nil},
		{"xmpp:chat@b.org?join", nil},
		{"xmpp:a@b.org/phone", nil},
		{"xmpp:b.org", nil},
		{"xmpp://me@b.org/a@b.org", nil},
		{"fooxmpp:a@b.org", nil},
		{"xmpp:", nil},
		{"two: xmpp:a@b.org, XMPP:c@d.org!", []xmppURIMatch{{5, 17, "a@b.org"}, {19, 31, "c@d.org"}}},
	}
	for _, c := range cases {
		got := findXMPPURIs([]rune(c.text))
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: got %+v want %+v", c.text, got, c.want)
		}
	}
}

// TestXMPPLinksBecomePills: a contact link becomes a ghost pill without m.mentions, the ghost is
// ensured once, rooms joined this session stay text, and links never override a mention.
func TestXMPPLinksBecomePills(t *testing.T) {
	x, p := newMentionTestClient()
	var ensured []networkid.UserID
	x.ensureLinkGhostHook = func(u networkid.UserID) { ensured = append(ensured, u) }

	c := &event.MessageEventContent{MsgType: event.MsgText, Body: "talk to xmpp:Carol@example.com or xmpp:carol@example.com"}
	x.applyInboundMentions(context.Background(), p, c, c.Body, replyFallback{}, nil, false, false)
	want := `talk to <a href="https://matrix.to/#/@g_carol_example.com:example.org">xmpp:Carol@example.com</a> or ` +
		`<a href="https://matrix.to/#/@g_carol_example.com:example.org">xmpp:carol@example.com</a>`
	if c.FormattedBody != want || c.Format != event.FormatHTML {
		t.Fatalf("formatted = %q", c.FormattedBody)
	}
	if c.Mentions != nil {
		t.Fatalf("links must not mention: %+v", c.Mentions)
	}
	if !reflect.DeepEqual(ensured, []networkid.UserID{"carol@example.com"}) {
		t.Fatalf("ensured = %v", ensured)
	}

	// A joined room's bare JID stays plain text.
	c = &event.MessageEventContent{MsgType: event.MsgText, Body: "see xmpp:" + menRoom}
	x.applyInboundMentions(context.Background(), p, c, c.Body, replyFallback{}, nil, false, false)
	if c.FormattedBody != "" || c.Format != "" {
		t.Fatalf("room link must stay text: %q", c.FormattedBody)
	}

	// Our own nick heuristic and a link in the same MUC message: both pills, only the nick mentions.
	c = mentionContent(x, p, "alice: add xmpp:dave@example.com", nil, false)
	if c.Mentions == nil || len(c.Mentions.UserIDs) != 1 || c.Mentions.UserIDs[0] != menMe {
		t.Fatalf("mentions = %+v", c.Mentions)
	}
	want = `<a href="https://matrix.to/#/@me:example.org">alice</a>: add ` +
		`<a href="https://matrix.to/#/@g_dave_example.com:example.org">xmpp:dave@example.com</a>`
	if c.FormattedBody != want {
		t.Fatalf("formatted = %q", c.FormattedBody)
	}

	// A mention reference covering the URI wins over the link.
	c = mentionContent(x, p, "xmpp:me@example.com hi", []mentionRef{{0, 19, "xmpp:me@example.com"}}, false)
	if c.Mentions == nil || len(c.Mentions.UserIDs) != 1 {
		t.Fatalf("reference must stay a mention: %+v", c.Mentions)
	}
}
