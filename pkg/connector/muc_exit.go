package connector

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/williamkray/jmpchat-matrix-bridge/pkg/telemetry"
)

// Removal of our own occupant by the room (unavailable presence for us, or a presence error from our
// occupant JID). A removal the room or a moderator chose (kick, ban, affiliation or members-only
// removal, destroy, a permanent error) is left alone: the next send or view joins again, and the user
// gets a notice. Any other removal (status 333 "removed because of an error", typically a broken s2s
// link; 332 service shutdown; an unavailable without a reason; a transient presence error) schedules
// an automatic re-join through the join watchdog (muc_join_health.go), with backoff when the room keeps
// dropping us. Without it the bridge stayed out of a busy room for 41 hours once (status 333).

// Timing (variables so tests can shorten them).
var (
	mucExitRejoinDelay  = 5 * time.Second  // wait before the first automatic re-join after a removal
	mucExitRepeatWindow = 10 * time.Minute // removals closer than this to the previous one back off
	mucExitNoticeEvery  = time.Hour        // at most one "removed, re-joining" notice per room per period
)

// mucExitHist is the per-room removal history of this session (xmppClient.mucExitHist, guarded by
// mucPendingJoinMu, cleared by resetMUCJoinState).
type mucExitHist struct {
	count     int       // removals within mucExitRepeatWindow of each other
	last      time.Time // last removal
	noticedAt time.Time // last "removed, re-joining" notice (rate limit, so a flapping room does not spam)
}

// mucExit is the verdict on one removal of our occupant.
type mucExit struct {
	rejoin bool   // schedule an automatic re-join
	reason string // short English label for logs and notices (never server text)
}

// classifyMUCExit decides from the presence signals (status codes, destroy, error condition) whether a
// removal is deliberate. cond is the presence error condition ("" for an unavailable presence).
func classifyMUCExit(info presenceInfo, cond string) mucExit {
	switch {
	case info.destroyed:
		return mucExit{reason: "room destroyed"}
	case info.hasStatus("301"):
		return mucExit{reason: "banned"}
	case info.hasStatus("307"):
		return mucExit{reason: "kicked"}
	case info.hasStatus("321"):
		return mucExit{reason: "affiliation changed"}
	case info.hasStatus("322"):
		return mucExit{reason: "room became members-only"}
	case cond != "" && mucJoinErrorPermanent(cond):
		return mucExit{reason: "error: " + cond}
	case cond != "":
		return mucExit{rejoin: true, reason: "error: " + cond}
	case info.hasStatus("333"):
		return mucExit{rejoin: true, reason: "server error, e.g. a broken server-to-server link"}
	case info.hasStatus("332"):
		return mucExit{rejoin: true, reason: "service shutting down"}
	}
	return mucExit{rejoin: true, reason: "no reason given"}
}

// mucExitRejoinWait is the wait before the automatic re-join after the n-th removal in a row.
func mucExitRejoinWait(n int) time.Duration {
	return mucExitRejoinDelay + mucJoinRetryDelay(n-1)
}

// onOwnMUCExit acts on a removal of our occupant (held nick = heldNick). Serve goroutine: memory only,
// notices go to a goroutine. A transient removal gets a want entry that the watchdog turns into a
// join (it skips rooms left on purpose, see retryMUCJoin).
func (x *xmppClient) onOwnMUCExit(room, heldNick string, info presenceInfo, cond string) {
	ex := classifyMUCExit(info, cond)
	now := time.Now()
	var wait time.Duration
	notice := false
	x.mucPendingJoinMu.Lock()
	// Our own nick change in flight: a non-compliant server may answer it with unavailable + 110 and no
	// 303. Re-joining with the old nick would rename us back; the nick change result decides.
	if x.mucNickChanges[room] != nil {
		x.mucPendingJoinMu.Unlock()
		x.log.Info().Str("room", room).Strs("status", info.statusCodes).Msg("Own MUC occupant unavailable during a nick change, not treated as a removal")
		return
	}
	// A presence error while our own join is in flight: onMUCJoinError (called next) retries or
	// reports it, so no second notice and no second want entry here.
	if _, pending := x.mucPendingJoin[room]; pending && cond != "" {
		x.mucPendingJoinMu.Unlock()
		return
	}
	if x.mucExitHist == nil {
		x.mucExitHist = make(map[string]*mucExitHist)
	}
	h := x.mucExitHist[room]
	if h == nil {
		h = &mucExitHist{}
		x.mucExitHist[room] = h
	}
	if !h.last.IsZero() && now.Sub(h.last) < mucExitRepeatWindow {
		h.count++
	} else {
		h.count = 1
	}
	h.last = now
	removals := h.count
	if ex.rejoin {
		wait = mucExitRejoinWait(h.count)
		if x.mucJoinWant == nil {
			x.mucJoinWant = make(map[string]*mucJoinWant)
		}
		w := x.mucJoinWant[room]
		if w == nil {
			w = &mucJoinWant{deadline: now.Add(wait), nickOverride: heldNick}
			x.mucJoinWant[room] = w
		}
		w.afterExit = true
		// At most one "removed" notice per room per mucExitNoticeEvery; the "re-joined" notice is owed
		// only for a posted one, and dies with the want entry (leave, permanent refusal, new session).
		if h.noticedAt.IsZero() || now.Sub(h.noticedAt) >= mucExitNoticeEvery {
			h.noticedAt = now
			w.rejoinNoticeOwed = true
			notice = true
		}
	} else {
		notice = true
	}
	x.mucPendingJoinMu.Unlock()
	ev := x.log.Warn().Str("room", room).Str("reason", ex.reason).Strs("status", info.statusCodes).
		Bool("rejoin", ex.rejoin).Int("removals", removals)
	if ex.rejoin {
		ev = ev.Dur("rejoin_in", wait)
	}
	ev.Msg("Removed from MUC room")
	if !notice {
		return
	}
	var text string
	if ex.rejoin {
		text = mucRemovedRejoiningNotice(room, ex.reason)
	} else {
		text = mucRemovedNotice(x.mucCmdPrefix(), room, ex.reason)
	}
	go x.postMUCExitNotice(room, ex.reason, text)
}

// noteMUCRejoinedLocked runs on confirmation of a join that followed a removal (want entry w): it posts
// the "re-joined" notice when the removal's notice was posted. Caller holds mucPendingJoinMu (Serve
// goroutine).
func (x *xmppClient) noteMUCRejoinedLocked(room string, w *mucJoinWant) {
	x.log.Info().Str("room", room).Int("attempts", w.attempts).Msg("Re-joined MUC room after removal")
	if w.rejoinNoticeOwed {
		go x.postMUCExitNotice(room, "rejoined", mucRejoinedNotice(room))
	}
}

// postMUCExitNotice sends a removal notice to the management room (own goroutine and root span).
func (x *xmppClient) postMUCExitNotice(room, reason, text string) {
	ctx, span := telemetry.Start(context.Background(), "xmpp.muc.removed_notice", trace.WithSpanKind(trace.SpanKindProducer))
	defer span.End()
	if span.IsRecording() {
		span.SetAttributes(attribute.String("xmpp.room.jid", room), attribute.String("xmpp.muc.exit_reason", reason))
	}
	x.notifyMUCManagement(ctx, room, text)
}

func mucRemovedRejoiningNotice(room, reason string) string {
	return fmt.Sprintf("The XMPP server removed the bridge from %s (%s). Re-joining automatically.", room, reason)
}

func mucRejoinedNotice(room string) string {
	return fmt.Sprintf("Re-joined %s.", room)
}

func mucRemovedNotice(prefix, room, reason string) string {
	return fmt.Sprintf("The bridge was removed from %s (%s) and does not re-join on its own. Sending a message there or `%s join %s` joins again.", room, reason, prefix, room)
}
