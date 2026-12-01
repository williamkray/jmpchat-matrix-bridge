package connector

import (
	"context"
	"strings"
	"testing"
	"time"
)

func exitPresence(from, inner string) string {
	return `<presence xmlns="jabber:client" type="unavailable" from="` + from + `">` + mucUserX + `<item affiliation="member" role="none"/>` + inner + `</x></presence>`
}

func TestClassifyMUCExit(t *testing.T) {
	cases := []struct {
		name   string
		info   presenceInfo
		cond   string
		rejoin bool
	}{
		{"333 error removal", presenceInfo{statusCodes: []string{"333", "110"}}, "", true},
		{"332 shutdown", presenceInfo{statusCodes: []string{"332", "110"}}, "", true},
		{"no reason", presenceInfo{statusCodes: []string{"110"}}, "", true},
		{"transient error", presenceInfo{}, "remote-server-timeout", true},
		{"not-acceptable", presenceInfo{}, "not-acceptable", true},
		{"kick", presenceInfo{statusCodes: []string{"307", "110"}}, "", false},
		{"ban", presenceInfo{statusCodes: []string{"301"}}, "", false},
		{"affiliation", presenceInfo{statusCodes: []string{"321", "110"}}, "", false},
		{"members-only", presenceInfo{statusCodes: []string{"322"}}, "", false},
		{"destroy", presenceInfo{destroyed: true, statusCodes: []string{"110"}}, "", false},
		{"kick wins over 333", presenceInfo{statusCodes: []string{"307", "333"}}, "", false},
		{"permanent error", presenceInfo{}, "forbidden", false},
	}
	for _, c := range cases {
		if got := classifyMUCExit(c.info, c.cond); got.rejoin != c.rejoin || got.reason == "" {
			t.Errorf("%s: %+v, want rejoin=%v", c.name, got, c.rejoin)
		}
	}
}

func TestParsePresenceDestroy(t *testing.T) {
	p := parseTestPresence(t, `<presence type='unavailable'><x xmlns='http://jabber.org/protocol/muc#user'><item role='none'/><destroy jid='new@conference.example.com'/><status code='110'/></x></presence>`)
	if !p.destroyed || !p.hasStatus("110") {
		t.Fatalf("%+v", p)
	}
}

// The incident: the room removes us with 110 + 333 (broken s2s link). The bridge re-joins on its own
// with the nick it held, tells the management room, and says so again once the room confirms.
func TestMUCErrorRemovalRejoinsAutomatically(t *testing.T) {
	r := newJHRig(t)
	x := r.x
	ours := jhRoom + "/held"
	x.mucOurOccupantJID = map[string]string{jhRoom: ours}
	serveStanza(t, x, exitPresence(ours, `<status code="333"/><status code="110"/>`))
	if x.getMUCOurOccupantJID(jhRoom) != "" {
		t.Fatal("occupant JID kept")
	}
	w := r.want(jhRoom)
	if w == nil || !w.afterExit || w.attempts != 0 || w.nickOverride != "held" {
		t.Fatalf("want = %+v", w)
	}
	waitNotices(t, r, 1)
	if !strings.Contains(r.notices[0], "Re-joining automatically") || !strings.Contains(r.notices[0], jhRoom) {
		t.Fatalf("notice = %q", r.notices[0])
	}

	gen := x.mucJoinGeneration()
	x.mucWatchdogRetries(context.Background(), gen, time.Now()) // not due yet
	if r.sentCount() != 0 {
		t.Fatal("re-joined before the delay")
	}
	x.mucWatchdogRetries(context.Background(), gen, time.Now().Add(mucExitRejoinWait(1)+time.Second))
	if r.sentCount() != 1 || r.sent[0] != "held" {
		t.Fatalf("sent = %v", r.sent)
	}
	if len(r.hists) != 1 || r.hists[0] == nil {
		t.Fatal("re-join without a history request")
	}

	// The room confirms: want dropped, one "re-joined" notice.
	serveStanza(t, x, `<presence xmlns="jabber:client" from="`+ours+`">`+mucUserX+`<item affiliation="member" role="participant"/><status code="110"/></x></presence>`)
	if x.getMUCOurOccupantJID(jhRoom) != ours {
		t.Fatal("join not confirmed")
	}
	if r.want(jhRoom) != nil {
		t.Fatal("want kept after confirmation")
	}
	waitNotices(t, r, 2)
	if !strings.HasPrefix(r.notices[1], "Re-joined "+jhRoom) {
		t.Fatalf("notice = %q", r.notices[1])
	}
}

// A room that keeps dropping us (join confirmed, removed again) backs off and posts one "removed" and one
// "re-joined" notice per hour, not one pair per cycle.
func TestMUCFlappingRoomBacksOffAndRateLimitsNotices(t *testing.T) {
	r := newJHRig(t)
	x := r.x
	ctx := context.Background()
	ours := jhRoom + "/alice"
	x.mucOurOccupantJID = map[string]string{jhRoom: ours}
	gen := x.mucJoinGeneration()
	for i := 1; i <= 3; i++ {
		before := time.Now()
		serveStanza(t, x, exitPresence(ours, `<status code="333"/><status code="110"/>`))
		w := r.want(jhRoom)
		if w == nil {
			t.Fatalf("removal %d: no want", i)
		}
		if got, min := w.deadline.Sub(before), mucExitRejoinWait(i); got < min {
			t.Fatalf("removal %d: wait %v, want at least %v", i, got, min)
		}
		x.mucWatchdogRetries(ctx, gen, time.Now().Add(time.Hour))
		if r.sentCount() != i {
			t.Fatalf("removal %d: %d joins sent", i, r.sentCount())
		}
		serveStanza(t, x, `<presence xmlns="jabber:client" from="`+ours+`">`+mucUserX+`<item role="participant"/><status code="110"/></x></presence>`)
		if x.getMUCOurOccupantJID(jhRoom) != ours || r.want(jhRoom) != nil {
			t.Fatalf("removal %d: re-join not confirmed", i)
		}
	}
	if mucExitRejoinWait(3) <= mucExitRejoinWait(1) {
		t.Fatal("no backoff")
	}
	time.Sleep(50 * time.Millisecond)
	if n := r.noticeCount(); n != 2 {
		t.Fatalf("notices = %d (%v), want 2", n, r.notices)
	}
}

// A presence error from our occupant JID goes through handlePresence with its condition: transient
// re-joins, permanent does not.
func TestMUCOccupantPresenceErrorRemoval(t *testing.T) {
	const errNS = `xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"`
	for cond, rejoin := range map[string]bool{"remote-server-timeout": true, "forbidden": false} {
		t.Run(cond, func(t *testing.T) {
			r := newJHRig(t)
			ours := jhRoom + "/alice"
			r.x.mucOurOccupantJID = map[string]string{jhRoom: ours}
			serveStanza(t, r.x, `<presence xmlns="jabber:client" type="error" from="`+ours+`"><error type="cancel"><`+cond+` `+errNS+`/></error></presence>`)
			if r.x.getMUCOurOccupantJID(jhRoom) != "" {
				t.Fatal("occupant JID kept")
			}
			if got := r.want(jhRoom) != nil; got != rejoin {
				t.Fatalf("want scheduled = %v, want %v", got, rejoin)
			}
			waitNotices(t, r, 1)
			if !strings.Contains(r.notices[0], "error: "+cond) {
				t.Fatalf("notice = %q", r.notices[0])
			}
		})
	}
}

// An unavailable + 110 without 303 during our own nick change is left to the nick-change result.
func TestMUCUnavailableDuringNickChangeIsNotARemoval(t *testing.T) {
	r := newJHRig(t)
	ours := jhRoom + "/alice"
	r.x.mucOurOccupantJID = map[string]string{jhRoom: ours}
	r.x.mucNickChanges = map[string]*mucNickChange{jhRoom: {}}
	serveStanza(t, r.x, exitPresence(ours, `<status code="110"/>`))
	if r.want(jhRoom) != nil {
		t.Fatal("nick change answer scheduled a re-join")
	}
	time.Sleep(30 * time.Millisecond)
	if r.noticeCount() != 0 {
		t.Fatal("notice during a nick change")
	}
}

// A kick (or any chosen removal) is not re-joined automatically; the user gets a notice naming the
// join command.
func TestMUCKickDoesNotRejoin(t *testing.T) {
	r := newJHRig(t)
	x := r.x
	ours := jhRoom + "/alice"
	x.mucOurOccupantJID = map[string]string{jhRoom: ours}
	serveStanza(t, x, exitPresence(ours, `<status code="307"/><status code="110"/>`))
	if r.want(jhRoom) != nil {
		t.Fatal("kick scheduled a re-join")
	}
	waitNotices(t, r, 1)
	if !strings.Contains(r.notices[0], "kicked") || !strings.Contains(r.notices[0], "!jabber join "+jhRoom) {
		t.Fatalf("notice = %q", r.notices[0])
	}
	x.mucWatchdogRetries(context.Background(), x.mucJoinGeneration(), time.Now().Add(time.Hour))
	if r.sentCount() != 0 {
		t.Fatal("watchdog joined after a kick")
	}
}

// Our own leave is never mistaken for a removal: leaveMUC forgets the occupant JID before sending, so the
// room's unavailable + 110 answer finds none (the delete is replayed here; leaveMUC needs a session).
func TestOwnLeaveIsNotARemoval(t *testing.T) {
	r := newJHRig(t)
	x := r.x
	ours := jhRoom + "/alice"
	x.mucOurOccupantJID = map[string]string{jhRoom: ours}
	// What leaveMUC does before sending.
	x.mucOurOccupantJIDMu.Lock()
	delete(x.mucOurOccupantJID, jhRoom)
	x.mucOurOccupantJIDMu.Unlock()
	serveStanza(t, x, exitPresence(ours, `<status code="110"/>`))
	if r.want(jhRoom) != nil {
		t.Fatal("leave answer scheduled a re-join")
	}
	time.Sleep(30 * time.Millisecond)
	if r.noticeCount() != 0 {
		t.Fatal("notice for our own leave")
	}
}

func waitNotices(t *testing.T, r *jhRig, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for r.noticeCount() < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := r.noticeCount(); got != n {
		t.Fatalf("notices = %d, want %d", got, n)
	}
}
