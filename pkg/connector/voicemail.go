package connector

import (
	"context"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/attribute"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"github.com/williamkray/jmpchat-matrix-bridge/pkg/telemetry"
)

// Voicemail of callers rejected by roster-only calls (plan: .plans/voicemail-clutter.md). JMP delivers
// a voicemail as a message from the caller's Cheogram JID with <subject>New Voicemail</subject>, an OOB
// URL and no body, and (only with JMP transcription enabled, minutes later) the transcription as a
// second message with <subject>Voicemail Transcription</subject> and the text as body.
//
// The filtered-call record and every decision live in the sipcalls extension (sipcalls_voicemail.go);
// this file is the call-free side: candidate detection on the live 1:1 path and the bridgev2 hooks.
// Without an extension (default build) nothing here changes how a message is bridged.
//
// MAM catch-up, on-view backfill and FetchMessages never bridge an archived body-less OOB message (they
// skip items without a body and do not read OOB), so a dropped voicemail cannot come back through the
// archive and only the live path needs the filter. Carbons are not filtered (spec).

const (
	voicemailSubjectNew           = "New Voicemail"
	voicemailSubjectTranscription = "Voicemail Transcription"
)

// voicemailItem is what the record keeps of a filtered voicemail so it can be bridged later, exactly as
// the live message would have been (same row id and stable ids, original time).
type voicemailItem struct {
	URL      string
	MsgID    string // bridgev2 message id of the live message (inboundMessageID)
	IDAttr   string
	StanzaID string
	OriginID string
	TS       time.Time
}

// voicemailCandidate reports whether a live 1:1 message looks like a JMP voicemail: subject (trimmed)
// "New Voicemail", an OOB URL, no text (an empty body, or a body that only repeats the URL, as OOB
// senders often add), no reaction, from a Cheogram 1:1 number JID. Returns the caller's E.164.
func voicemailCandidate(fromBare string, subject *string, body, oobURL, reactionTarget string) (string, bool) {
	if subject == nil || strings.TrimSpace(*subject) != voicemailSubjectNew || oobURL == "" || reactionTarget != "" {
		return "", false
	}
	if b := strings.TrimSpace(body); b != "" && b != oobURL {
		return "", false
	}
	return cheogramE164(fromBare)
}

// transcriptionCandidate reports whether a live 1:1 message is a JMP voicemail transcription: subject
// (trimmed) "Voicemail Transcription", a non-empty body, from a Cheogram 1:1 number JID.
func transcriptionCandidate(fromBare string, subject *string, body string) (string, bool) {
	if subject == nil || strings.TrimSpace(*subject) != voicemailSubjectTranscription || strings.TrimSpace(body) == "" {
		return "", false
	}
	return cheogramE164(fromBare)
}

// voicemailSeamActive reports whether an extension that handles voicemail is compiled in and active
// (calls enabled). Memory only.
func (x *xmppClient) voicemailSeamActive() bool {
	return x != nil && x.conn != nil && x.conn.extension() != nil && x.conn.extension().voicemailActive()
}

// voicemailFilterOn reports whether the login has the voicemail filter on (memory only, Serve allowed).
func (x *xmppClient) voicemailFilterOn() bool {
	if !x.voicemailSeamActive() {
		return false
	}
	return x.conn.extension().voicemailFilterEnabled(x.loginID)
}

// loopContext returns the portal-event-loop context stored by MutateContext (bridgev2 calls
// ShouldCreatePortal without one), or a background context.
func (m *jabberRemoteMessage) loopContext() context.Context {
	if m.loopCtx != nil {
		return m.loopCtx
	}
	return context.Background()
}

// filterVoicemailInLoop runs the voicemail filter for a candidate message. It is called from
// ShouldCreatePortal, i.e. in the portal event loop and only when the portal has no Matrix room.
//
// Why ShouldCreatePortal: bridgev2 (handleRemoteEvent) decides on portal creation before any pre-handler
// or ConvertMessage runs, so a later hook could only drop the message after the room exists. Deciding on
// the Serve goroutine is not allowed (DB and Matrix HTTP), and deciding in a goroutine before queueing
// would leave a window between the "no portal" check and the queueing and reorder the message against
// later ones. ShouldCreatePortal runs in the portal event loop (serialized with every other event of
// this number, including the transcription's promotion), is only asked when the portal has no Matrix
// room (exactly the "no portal exists" condition) and returning false drops the event with nothing
// created. bridgev2 then calls no post-handler, so the handling span is ended here.
func (m *jabberRemoteMessage) filterVoicemailInLoop() bool {
	if m.vmDecided {
		return m.vmFiltered
	}
	m.vmDecided = true
	ctx := m.loopContext()
	if m.x == nil || !m.x.voicemailSeamActive() {
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	sctx, span := telemetry.StartChild(cctx, "bridge.voicemail_filter")
	filtered, reason := m.x.conn.extension().filterVoicemail(sctx, m.x, m.vmE164, *m.vm)
	if span.IsRecording() {
		span.SetAttributes(attribute.Bool("filtered", filtered), attribute.String("reason", reason),
			attribute.String("xmpp.peer.jid", string(m.portalKey.ID)))
	}
	span.End()
	lg := m.x.logFor(ctx)
	if filtered {
		lg.Info().Str("from", m.vmE164).Str("id", string(m.id)).
			Msg("Voicemail from a roster-filtered caller kept out of chats (linked in the blocked-call notice)")
		m.vmFiltered = true
		// Polled by MAM catch-up from now on (this session), so a transcription missed live is still found
		// (queueMAMVoicemailPromote). Catch-up starts at the last 2 minutes, so no older texts are replayed.
		m.x.addPortalIDForMAMCatchUp(string(m.portalKey.ID))
		telemetry.EndRemoteEvent(ctx) // no PostHandle for an event dropped by ShouldCreatePortal
		return true
	}
	lg.Debug().Str("from", m.vmE164).Str("reason", reason).Msg("Voicemail not filtered, bridging it normally")
	// Deferred from the live path (they must not run for a filtered voicemail: the new-portal backfill
	// would create the room from older archived texts, and catch-up would poll the number).
	m.x.addPortalIDForMAMCatchUp(string(m.portalKey.ID))
	m.x.maybeTriggerBackfillOnNewPortal(ctx, m.portalKey)
	return false
}

// voicemailPromoteEvent bridges a filtered voicemail when its transcription arrives. The live path
// queues it right before the transcription (same portal, so the portal event loop handles it first);
// its content is loaded from the record in the loop. Without a stored voicemail for the number it is
// dropped without side effects.
type voicemailPromoteEvent struct {
	*jabberRemoteMessage
	e164   string
	loaded bool
	ok     bool
}

var (
	_ bridgev2.RemoteMessage              = (*voicemailPromoteEvent)(nil)
	_ bridgev2.RemotePreHandlerWithResult = (*voicemailPromoteEvent)(nil)
	_ bridgev2.RemotePostHandler          = (*voicemailPromoteEvent)(nil)
)

func newVoicemailPromoteEvent(x *xmppClient, key networkid.PortalKey, sender bridgev2.EventSender, e164 string) *voicemailPromoteEvent {
	return &voicemailPromoteEvent{jabberRemoteMessage: &jabberRemoteMessage{portalKey: key, sender: sender, x: x}, e164: e164}
}

// load reads the stored voicemail once (portal event loop) and fills the message fields from it.
func (e *voicemailPromoteEvent) load(ctx context.Context) bool {
	if e.loaded {
		return e.ok
	}
	e.loaded = true
	if e.x == nil || !e.x.voicemailSeamActive() {
		return false
	}
	vm, ok := e.x.conn.extension().storedVoicemail(ctx, e.x.loginID, e.e164)
	if !ok || vm.MsgID == "" || vm.URL == "" {
		return false
	}
	e.ok = true
	e.id = networkid.MessageID(vm.MsgID)
	e.oobURL = vm.URL
	// The body repeats the URL: captionFromBodyWithOOB drops it when the media is re-uploaded, and when
	// the download fails the fallback text is the link instead of an empty message.
	e.body = vm.URL
	e.idAttr = vm.IDAttr
	e.stanzaID = vm.StanzaID
	e.originID = vm.OriginID
	e.timestamp = vm.TS
	return true
}

// ShouldCreatePortal (portal event loop, no Matrix room yet): create the room only for a stored voicemail.
func (e *voicemailPromoteEvent) ShouldCreatePortal() bool {
	ctx := e.loopContext()
	if !e.load(ctx) {
		telemetry.EndRemoteEvent(ctx)
		return false
	}
	e.x.addPortalIDForMAMCatchUp(string(e.portalKey.ID))
	return true
}

// PreHandleWithResult drops the event when nothing is stored (the room existed already, so
// ShouldCreatePortal was not asked).
func (e *voicemailPromoteEvent) PreHandleWithResult(ctx context.Context, _ *bridgev2.Portal) *bridgev2.EventHandlingResult {
	if !e.load(ctx) {
		telemetry.EndRemoteEvent(ctx)
		res := bridgev2.EventHandlingResultIgnored
		return &res
	}
	zerolog.Ctx(ctx).Info().Str("from", e.e164).Str("id", string(e.id)).Msg("Transcription arrived: bridging the filtered voicemail")
	return nil
}

// PostHandle edits the blocked-call notice and deletes the record once the voicemail's row exists (also
// when it had been bridged already), then ends the handling span. bridgev2 calls it whatever the result
// of the message handling was: when no row exists (intent, conversion or send failed) the record and the
// notice stay, so the next transcription can try again and the link is not lost. No receipt: the
// voicemail had none to answer.
func (e *voicemailPromoteEvent) PostHandle(ctx context.Context, portal *bridgev2.Portal) {
	if e.ok && e.x != nil && e.x.voicemailSeamActive() && e.x.messageBridged(ctx, e.portalKey, e.id) {
		var room id.RoomID
		if portal != nil {
			room = portal.MXID
		}
		e.x.conn.extension().voicemailPromoted(ctx, e.x.loginID, e.e164, room)
	} else if e.ok {
		zerolog.Ctx(ctx).Warn().Str("from", e.e164).Str("id", string(e.id)).Msg("Filtered voicemail was not bridged; keeping it in the blocked-call notice")
	}
	telemetry.EndRemoteEvent(ctx)
}

// queueMAMVoicemailPromote queues the promote event before an archived voicemail transcription that is
// about to be queued (MAM catch-up / on-view backfill goroutines; the transcription is missed live when
// the bridge was not connected). No-op for anything else.
func (x *xmppClient) queueMAMVoicemailPromote(ctx context.Context, key networkid.PortalKey, item mamResultItem, sender bridgev2.EventSender) {
	if item.Retract != nil || item.Extras.Replace != "" || item.Extras.Encryption != "" {
		return
	}
	if e164, ok := transcriptionCandidate(bareJID(item.From), item.Extras.Subject, item.Body); ok && x.voicemailSeamActive() {
		x.queueRemoteEvent(ctx, newVoicemailPromoteEvent(x, key, sender, e164))
	}
}
