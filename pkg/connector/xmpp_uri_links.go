package connector

import (
	"context"
	"net/url"
	"strings"
	"unicode"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
	"mellium.im/xmpp/jid"
)

// Inbound xmpp: links (XMPP -> Matrix): an RFC 5122 xmpp: URI in a message body that names a contact's
// bare JID becomes a link to that contact's ghost (https://matrix.to/#/<ghost mxid>). Matrix clients
// render it as a clickable user pill, and "Message" on it opens a DM through bridgev2's ghost DM invite
// (handleGhostDMInvite -> ResolveIdentifier, same lower-cased bare JID as the ghost id). Links are not
// mentions: they never go into m.mentions. Rooms (?join or another non-contact action, a room joined
// this session, a JID disco already called a MUC, a MUC-looking domain), full JIDs (occupants, resources)
// and domain-only JIDs stay plain text. The body is never changed; only formatted_body gets the link.

const (
	// maxXMPPLinks caps the xmpp: links turned into pills per message.
	maxXMPPLinks = 10
	// maxXMPPLinkGhostEnsures caps the ghosts looked up / registered per message for links.
	maxXMPPLinkGhostEnsures = 3
	// maxXMPPURIRunes is the longest xmpp: URI considered.
	maxXMPPURIRunes = 512
)

// xmppURIMatch is one linkable xmpp: URI: [begin, end) in code points and the lower-cased bare JID.
type xmppURIMatch struct {
	begin, end int
	bare       string
}

// xmppLinkActions are the RFC 5122 query actions that address a contact (no query = plain link).
var xmppLinkActions = map[string]bool{"": true, "message": true, "roster": true, "subscribe": true}

// findXMPPURIs (pure) returns the xmpp: URIs in runes that name a bare contact JID, in order, at most
// maxXMPPLinks. The scheme is case-insensitive and must not continue a word; the URI ends at whitespace,
// <, >, " or ' and loses trailing sentence punctuation. The authority form (xmpp://) is skipped.
func findXMPPURIs(runes []rune) []xmppURIMatch {
	var out []xmppURIMatch
	n := len(runes)
	for i := 0; i+5 < n && len(out) < maxXMPPLinks; i++ {
		if !strings.EqualFold(string(runes[i:i+5]), "xmpp:") {
			continue
		}
		if i > 0 {
			if p := runes[i-1]; isMentionWordRune(p) || p == '+' || p == '-' || p == '.' {
				continue
			}
		}
		end := i + 5
		for end < n && !isXMPPURIStop(runes[end]) {
			end++
		}
		for end > i+5 && strings.ContainsRune(".,;:!?)]}", runes[end-1]) {
			end--
		}
		if end-i > maxXMPPURIRunes {
			i = end - 1
			continue
		}
		if bare, ok := linkableXMPPURI(string(runes[i+5 : end])); ok {
			out = append(out, xmppURIMatch{begin: i, end: end, bare: bare})
		}
		if end > i+5 {
			i = end - 1
		}
	}
	return out
}

// isXMPPURIStop reports whether r ends an xmpp: URI in running text.
func isXMPPURIStop(r rune) bool {
	return unicode.IsSpace(r) || r == '<' || r == '>' || r == '"' || r == '\''
}

// linkableXMPPURI parses the part after "xmpp:" and returns the lower-cased bare JID when it names a
// contact: a localpart, no resource, no MUC-looking domain and a contact action.
func linkableXMPPURI(rest string) (string, bool) {
	if rest == "" || strings.HasPrefix(rest, "/") {
		return "", false
	}
	if i := strings.IndexByte(rest, '#'); i >= 0 {
		rest = rest[:i]
	}
	path, query, _ := strings.Cut(rest, "?")
	action, _, _ := strings.Cut(query, ";")
	if !xmppLinkActions[strings.ToLower(action)] {
		return "", false
	}
	raw, err := url.PathUnescape(path)
	if err != nil || raw == "" {
		return "", false
	}
	j, err := jid.Parse(strings.ToLower(raw))
	if err != nil || j.Localpart() == "" || j.Resourcepart() != "" {
		return "", false
	}
	bare := j.String()
	if isMUCJID(bare) {
		return "", false
	}
	return bare, true
}

// knownMUCRoom reports whether disco already called bare a MUC on this client (cache only, no IQ).
func (x *xmppClient) knownMUCRoom(bare string) bool {
	x.mucCacheMu.RLock()
	defer x.mucCacheMu.RUnlock()
	return x.mucCache[bare]
}

// xmppLinkRanges finds the linkable xmpp: URIs of text and maps them to Matrix users: our own login
// JID is the bridged user, any other contact its ghost. Runs in the portal event loop (it may look up
// and register up to maxXMPPLinkGhostEnsures ghosts, so the pill shows a name and the profile exists).
func (x *xmppClient) xmppLinkRanges(ctx context.Context, portal *bridgev2.Portal, text string) []mentionRange {
	if !strings.Contains(strings.ToLower(text), "xmpp:") {
		return nil
	}
	runes := []rune(text)
	if len(runes) > maxMentionHeuristicRunes {
		return nil
	}
	var out []mentionRange
	ensured := map[networkid.UserID]bool{}
	for _, m := range findXMPPURIs(runes) {
		if x.isJoinedRoomBare(m.bare) || x.knownMUCRoom(m.bare) {
			continue
		}
		var mxid id.UserID
		if strings.EqualFold(m.bare, string(x.loginID)) {
			mxid = x.ownMXID()
		} else {
			uid := networkid.UserID(m.bare)
			mxid = x.ghostMXID(portal, uid)
			if mxid != "" && !ensured[uid] && len(ensured) < maxXMPPLinkGhostEnsures {
				ensured[uid] = true
				x.ensureLinkGhost(ctx, portal, uid)
			}
		}
		if mxid != "" {
			out = append(out, mentionRange{begin: m.begin, end: m.end, mxid: mxid})
		}
	}
	return out
}

// ensureLinkGhost makes sure the linked contact's ghost exists with a name (DB lookup, and on first
// sight the profile write that registers it), so the pill renders a name and the user panel loads.
func (x *xmppClient) ensureLinkGhost(ctx context.Context, portal *bridgev2.Portal, uid networkid.UserID) {
	if x.ensureLinkGhostHook != nil {
		x.ensureLinkGhostHook(uid)
		return
	}
	if ctx == nil || portal == nil || portal.Bridge == nil || x.login == nil || x.login.Client == nil {
		return
	}
	ghost, err := portal.Bridge.GetGhostByID(ctx, uid)
	if err != nil || ghost == nil {
		x.logFor(ctx).Debug().Err(err).Str("ghost_id", string(uid)).Msg("xmpp: link: ghost lookup failed")
		return
	}
	// A non-aggressive event type: GetUserInfo only runs while the ghost has no name/avatar state yet.
	ghost.UpdateInfoIfNecessary(ctx, x.login, bridgev2.RemoteEventChatResync)
}
