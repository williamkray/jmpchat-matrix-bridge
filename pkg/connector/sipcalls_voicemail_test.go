//go:build sipcalls

package connector

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

// fakeVMKV is an in-memory vmKVStore.
type fakeVMKV struct {
	mu     sync.Mutex
	m      map[database.Key]string
	getErr error
	setErr error
}

func newFakeVMKV() *fakeVMKV { return &fakeVMKV{m: map[database.Key]string{}} }

func (f *fakeVMKV) GetWithError(_ context.Context, k database.Key) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return "", f.getErr
	}
	return f.m[k], nil
}

func (f *fakeVMKV) SetWithError(_ context.Context, k database.Key, v string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.setErr != nil {
		return f.setErr
	}
	f.m[k] = v
	return nil
}

func (f *fakeVMKV) DeleteWithError(_ context.Context, k database.Key) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.m, k)
	return nil
}

func (f *fakeVMKV) listPrefix(_ context.Context, prefix string) (map[database.Key]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[database.Key]string{}
	for k, v := range f.m {
		if strings.HasPrefix(string(k), prefix) {
			out[k] = v
		}
	}
	return out, nil
}

func (f *fakeVMKV) record(t *testing.T, k database.Key) *vmRecord {
	t.Helper()
	f.mu.Lock()
	raw, ok := f.m[k]
	f.mu.Unlock()
	if !ok {
		return nil
	}
	var r vmRecord
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

func (f *fakeVMKV) put(t *testing.T, k database.Key, r *vmRecord) {
	t.Helper()
	if err := saveVMRecord(context.Background(), f, k, r); err != nil {
		t.Fatal(err)
	}
}

func setVMClock(t *testing.T, now time.Time) {
	t.Helper()
	saved := vmNow
	vmNow = func() time.Time { return now }
	t.Cleanup(func() { vmNow = saved })
}

func TestDecideVoicemailFilter(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	waiting := &vmRecord{Notice: "$n", Room: "!mgmt", State: vmStateWaiting, Exp: now.Add(time.Minute).Unix()}
	expired := &vmRecord{Notice: "$n", Room: "!mgmt", State: vmStateWaiting, Exp: now.Unix()}
	stored := &vmRecord{Notice: "$n", Room: "!mgmt", State: vmStateVoicemail, Exp: now.Add(time.Hour).Unix()}
	noNotice := &vmRecord{Room: "!mgmt", State: vmStateWaiting, Exp: now.Add(time.Minute).Unix()}
	const u = "https://jmp.chat/vm/a.mp3"
	ok := vmFilterInput{PrefOn: true, Record: waiting, Now: now, RosterLoaded: true, URL: u}
	with := func(f func(*vmFilterInput)) vmFilterInput { in := ok; f(&in); return in }
	tests := []struct {
		name   string
		in     vmFilterInput
		filter bool
		reason string
	}{
		{"all conditions hold", ok, true, ""},
		{"pref off", with(func(i *vmFilterInput) { i.PrefOn = false }), false, "pref_off"},
		{"portal exists", with(func(i *vmFilterInput) { i.PortalExists = true }), false, "portal_exists"},
		{"no record", with(func(i *vmFilterInput) { i.Record = nil }), false, "no_record"},
		{"record expired", with(func(i *vmFilterInput) { i.Record = expired }), false, "expired"},
		{"voicemail already stored", with(func(i *vmFilterInput) { i.Record = stored }), false, "not_waiting"},
		{"record without notice", with(func(i *vmFilterInput) { i.Record = noNotice }), false, "no_notice"},
		{"roster not loaded", with(func(i *vmFilterInput) { i.RosterLoaded = false }), false, "roster_not_loaded"},
		{"in roster", with(func(i *vmFilterInput) { i.InRoster = true }), false, "in_roster"},
		{"http url", with(func(i *vmFilterInput) { i.URL = "http://jmp.chat/a.mp3" }), false, "bad_url"},
		{"url with markdown breaker", with(func(i *vmFilterInput) { i.URL = "https://jmp.chat/a>b" }), false, "bad_url"},
		{"empty url", with(func(i *vmFilterInput) { i.URL = "" }), false, "bad_url"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, r := decideVoicemailFilter(tt.in)
			if f != tt.filter || r != tt.reason {
				t.Fatalf("got (%v, %q), want (%v, %q)", f, r, tt.filter, tt.reason)
			}
		})
	}
}

// vmRig is an xmppClient wired to a calls extension with the voicemail filter on, a fake KV store and
// recorded notice edits.
type vmRig struct {
	ext   *callsExt
	x     *xmppClient
	kv    *fakeVMKV
	got   *[]bridgev2.RemoteEvent
	mu    sync.Mutex
	edits []string
	eErr  error
}

const vmTestNum = "+15559990000"

func newVMRig(t *testing.T) *vmRig {
	t.Helper()
	r := &vmRig{kv: newFakeVMKV()}
	c := &JabberConnector{}
	r.ext = newCallsExt(c)
	r.ext.enabled = true
	r.ext.vmKV = r.kv
	r.ext.editFn = func(_ context.Context, room id.RoomID, notice id.EventID, text string) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.eErr != nil {
			return r.eErr
		}
		r.edits = append(r.edits, string(room)+" "+string(notice)+" "+text)
		return nil
	}
	c.extnOnce.Do(func() { c.extn = r.ext })
	r.x, r.got = hookClient()
	r.x.conn = c
	r.ext.accounts[r.x.loginID] = &loginCalls{id: r.x.loginID, prefs: callPrefs{RosterOnly: true, VoicemailFilter: true}}
	r.x.applyRosterItems(true, rosterEntry{jid: "+15550001111@cheogram.com"})
	return r
}

func (r *vmRig) key() database.Key { return vmKey(r.x.loginID, vmTestNum) }

func (r *vmRig) waiting(t *testing.T, now time.Time) {
	t.Helper()
	r.kv.put(t, r.key(), &vmRecord{Notice: "$notice", Room: "!mgmt:example.com", At: now.Unix(), Exp: now.Add(vmWaitTTL).Unix(), State: vmStateWaiting})
}

func (r *vmRig) editList() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.edits...)
}

// deliverVoicemail runs the live voicemail stanza and returns the queued message.
func (r *vmRig) deliverVoicemail(t *testing.T) *jabberRemoteMessage {
	t.Helper()
	n := len(*r.got)
	runHandler(t, r.x, testVoicemailStanza)
	if len(*r.got) != n+1 {
		t.Fatalf("queued %d events", len(*r.got)-n)
	}
	return (*r.got)[n].(*jabberRemoteMessage)
}

func TestVoicemailFilteredAndPromoted(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.waiting(t, now)

	m := r.deliverVoicemail(t)
	if m.vm == nil || m.vm.URL != "https://jmp.chat/vm/abc.mp3" || m.vm.MsgID != "vm1" || m.vm.StanzaID != "S1" {
		t.Fatalf("candidate not marked: %+v", m.vm)
	}
	if _, known := r.x.knownMAMSnapshot()["+15559990000@cheogram.com"]; known {
		t.Fatal("catch-up registration must wait for the decision")
	}
	if m.ShouldCreatePortal() {
		t.Fatal("filtered voicemail must not create a portal")
	}
	if m.ShouldCreatePortal() { // decided once
		t.Fatal("second call changed the decision")
	}
	rec := r.kv.record(t, r.key())
	if rec == nil || rec.State != vmStateVoicemail || rec.URL != "https://jmp.chat/vm/abc.mp3" || rec.MsgID != "vm1" ||
		rec.StanzaID != "S1" || rec.Exp != now.Add(vmStoredTTL).Unix() || rec.Notice != "$notice" {
		t.Fatalf("record = %+v", rec)
	}
	edits := r.editList()
	if len(edits) != 1 || !strings.HasPrefix(edits[0], "!mgmt:example.com $notice Blocked a call from +15559990000") ||
		!strings.Contains(edits[0], "They left a voicemail: <https://jmp.chat/vm/abc.mp3>") ||
		!strings.Contains(edits[0], "`!jabber pm +15559990000`") {
		t.Fatalf("edits = %q", edits)
	}

	// The transcription: a promote event is queued first, then the transcription itself.
	n := len(*r.got)
	runHandler(t, r.x, testTranscriptionStanza)
	if len(*r.got) != n+2 {
		t.Fatalf("transcription queued %d events, want 2", len(*r.got)-n)
	}
	p, ok := (*r.got)[n].(*voicemailPromoteEvent)
	if !ok {
		t.Fatalf("first event is %T", (*r.got)[n])
	}
	if tr := (*r.got)[n+1].(*jabberRemoteMessage); tr.body != "hello there" || tr.vm != nil || !tr.ShouldCreatePortal() {
		t.Fatalf("transcription not bridged normally: %+v", tr)
	}
	if !p.ShouldCreatePortal() {
		t.Fatal("promote must create the portal")
	}
	if p.GetID() != "vm1" || p.oobURL != "https://jmp.chat/vm/abc.mp3" || p.body != p.oobURL || p.stanzaID != "S1" || p.GetType() != bridgev2.RemoteEventMessage {
		t.Fatalf("promote event = id %q oob %q body %q sid %q type %v", p.GetID(), p.oobURL, p.body, p.stanzaID, p.GetType())
	}
	if res := p.PreHandleWithResult(context.Background(), nil); res != nil {
		t.Fatalf("pre-handle dropped the promote: %+v", res)
	}
	// Handling failed (no row): record and notice stay.
	bridged := false
	r.x.bridgedHook = func(key networkid.PortalKey, mid networkid.MessageID) bool {
		return bridged && mid == "vm1" && key.ID == "+15559990000@cheogram.com"
	}
	p.PostHandle(context.Background(), &bridgev2.Portal{Portal: &database.Portal{MXID: "!chat:example.com"}})
	if rec := r.kv.record(t, r.key()); rec == nil || rec.State != vmStateVoicemail || len(r.editList()) != 1 {
		t.Fatalf("failed promote touched the record/notice: %+v, edits %d", rec, len(r.editList()))
	}
	bridged = true
	p.PostHandle(context.Background(), &bridgev2.Portal{Portal: &database.Portal{MXID: "!chat:example.com"}})
	if r.kv.record(t, r.key()) != nil {
		t.Fatal("record not deleted after promotion")
	}
	edits = r.editList()
	if len(edits) != 2 || !strings.Contains(edits[1], "transcribed and moved into [the chat with +15559990000](https://matrix.to/#/%21chat:example.com)") ||
		!strings.Contains(edits[1], "They left a voicemail: <https://jmp.chat/vm/abc.mp3>") {
		t.Fatalf("promotion edit = %q", edits)
	}
	// A second transcription finds nothing: the promote is dropped.
	runHandler(t, r.x, testTranscriptionStanza)
	p2 := (*r.got)[len(*r.got)-2].(*voicemailPromoteEvent)
	if p2.ShouldCreatePortal() {
		t.Fatal("promote without a record must not create a portal")
	}
	if res := p2.PreHandleWithResult(context.Background(), nil); res == nil || !res.Ignored {
		t.Fatalf("promote without a record not ignored: %+v", res)
	}
}

func TestVoicemailFailOpen(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	cases := []struct {
		name   string
		setup  func(t *testing.T, r *vmRig)
		reason string
		keep   string // state expected afterwards ("" = no record)
	}{
		{"no record", func(*testing.T, *vmRig) {}, "no_record", ""},
		{"record expired", func(t *testing.T, r *vmRig) { r.waiting(t, now.Add(-vmWaitTTL)) }, "expired", ""},
		{"in roster", func(t *testing.T, r *vmRig) {
			r.waiting(t, now)
			r.x.applyRosterItems(false, rosterEntry{jid: "+15559990000@cheogram.com"})
		}, "in_roster", vmStateWaiting},
		{"db read error", func(t *testing.T, r *vmRig) { r.waiting(t, now); r.kv.getErr = errors.New("db down") }, "db_error", vmStateWaiting},
		{"db write error", func(t *testing.T, r *vmRig) { r.waiting(t, now); r.kv.setErr = errors.New("db down") }, "db_error", vmStateWaiting},
		{"edit fails", func(t *testing.T, r *vmRig) { r.waiting(t, now); r.eErr = errors.New("no bot") }, "edit_failed", vmStateWaiting},
		{"pref turned off", func(t *testing.T, r *vmRig) {
			r.waiting(t, now)
			r.ext.accounts[r.x.loginID].prefs.VoicemailFilter = false
		}, "pref_off", vmStateWaiting},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newVMRig(t)
			tc.setup(t, r)
			ok, reason := r.ext.filterVoicemail(context.Background(), r.x, vmTestNum, voicemailItem{URL: "https://jmp.chat/vm/abc.mp3", MsgID: "vm1"})
			if ok || reason != tc.reason {
				t.Fatalf("got (%v, %q), want (false, %q)", ok, reason, tc.reason)
			}
			r.kv.getErr, r.kv.setErr = nil, nil
			rec := r.kv.record(t, r.key())
			switch {
			case tc.keep == "" && rec != nil:
				t.Fatalf("record left: %+v", rec)
			case tc.keep != "" && (rec == nil || rec.State != tc.keep || rec.URL != ""):
				t.Fatalf("record = %+v, want state %q", rec, tc.keep)
			}
		})
	}

	// Through the event: a failed decision bridges the voicemail normally and runs the deferred work.
	r := newVMRig(t)
	r.waiting(t, now)
	r.eErr = errors.New("no bot")
	m := r.deliverVoicemail(t)
	if !m.ShouldCreatePortal() {
		t.Fatal("failed filter must create the portal (fail open)")
	}
	if _, known := r.x.knownMAMSnapshot()["+15559990000@cheogram.com"]; !known {
		t.Fatal("deferred catch-up registration not done")
	}
}

func TestVoicemailNotMarked(t *testing.T) {
	r := newVMRig(t)
	r.ext.accounts[r.x.loginID].prefs.VoicemailFilter = false
	if m := r.deliverVoicemail(t); m.vm == nil || !m.ShouldCreatePortal() {
		t.Fatal("pref off: voicemail must be marked (duplicate check) but bridged as before")
	}
	r.ext.accounts[r.x.loginID].prefs.VoicemailFilter = true
	// Not a voicemail: plain OOB from a number, and a voicemail from a non-Cheogram JID.
	runHandler(t, r.x, `<message type="chat" from="+15559990000@cheogram.com" id="o1"><x xmlns="jabber:x:oob"><url>https://jmp.chat/a.jpg</url></x></message>`)
	runHandler(t, r.x, `<message type="chat" from="bob@example.com" id="o2"><subject>New Voicemail</subject><x xmlns="jabber:x:oob"><url>https://jmp.chat/a.mp3</url></x></message>`)
	for _, e := range (*r.got)[1:] {
		if m := e.(*jabberRemoteMessage); m.vm != nil {
			t.Fatalf("non-voicemail marked: %s", m.id)
		}
	}
	// Calls disabled: never marked.
	r.ext.enabled = false
	if m := r.deliverVoicemail(t); m.vm != nil {
		t.Fatal("calls disabled: voicemail marked")
	}
}

func TestStoredVoicemailExpiry(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.kv.put(t, r.key(), &vmRecord{Notice: "$n", Room: "!m", State: vmStateVoicemail, Exp: now.Unix(), URL: "https://jmp.chat/a.mp3", MsgID: "vm1"})
	if _, ok := r.ext.storedVoicemail(context.Background(), r.x.loginID, vmTestNum); ok {
		t.Fatal("expired voicemail returned")
	}
	if r.kv.record(t, r.key()) != nil {
		t.Fatal("expired record not deleted")
	}
	r.waiting(t, now)
	if _, ok := r.ext.storedVoicemail(context.Background(), r.x.loginID, vmTestNum); ok {
		t.Fatal("waiting record is not a stored voicemail")
	}
	ts := now.Add(-time.Hour).Truncate(time.Millisecond)
	r.kv.put(t, r.key(), &vmRecord{Notice: "$n", Room: "!m", State: vmStateVoicemail, Exp: now.Add(time.Hour).Unix(),
		URL: "https://jmp.chat/a.mp3", MsgID: "vm1", IDAttr: "vm1", OriginID: "O1", TS: ts.UnixMilli()})
	vm, ok := r.ext.storedVoicemail(context.Background(), r.x.loginID, vmTestNum)
	if !ok || vm.URL != "https://jmp.chat/a.mp3" || vm.MsgID != "vm1" || vm.OriginID != "O1" || !vm.TS.Equal(ts) {
		t.Fatalf("stored = %+v %v", vm, ok)
	}
}

func TestFilteredCallRecord(t *testing.T) {
	setup := func(t *testing.T, vmOn bool) (*inviteHarness, *fakeVMKV) {
		h := newInviteHarness(t)
		kv := newFakeVMKV()
		h.x.vmKV = kv
		h.x.notifyIDFn = func(_ context.Context, room id.RoomID, text string) (id.EventID, error) {
			h.notices <- string(room) + " " + text
			return "$notice1", nil
		}
		h.enable(t)
		if vmOn {
			if err := h.x.setVoicemailFilter(context.Background(), h.ul(), true); err != nil {
				t.Fatal(err)
			}
		}
		h.client.applyRosterItems(true, rosterEntry{jid: "+15550001111@cheogram.com"})
		return h, kv
	}
	key := vmKey("me@example.com", "+19998887777")

	t.Run("pref off writes nothing", func(t *testing.T) {
		h, kv := setup(t, false)
		h.invite("+19998887777", "")
		select {
		case <-h.notices:
		case <-time.After(5 * time.Second):
			t.Fatal("no notice")
		}
		time.Sleep(50 * time.Millisecond)
		if rec := kv.record(t, key); rec != nil {
			t.Fatalf("record written with the pref off: %+v", rec)
		}
	})
	t.Run("pref on records and repeat invites refresh", func(t *testing.T) {
		t0 := time.Unix(1_800_000_000, 0)
		setVMClock(t, t0)
		h, kv := setup(t, true)
		h.invite("+19998887777", "")
		waitFor(t, "record", func() bool { return kv.record(t, key) != nil })
		rec := kv.record(t, key)
		if rec.State != vmStateWaiting || rec.Notice != "$notice1" || rec.Room != "!mgmt:example.com" || rec.Exp != t0.Add(vmWaitTTL).Unix() {
			t.Fatalf("record = %+v", rec)
		}
		t1 := t0.Add(10 * time.Minute)
		vmNow = func() time.Time { return t1 }
		h.invite("+19998887777", "") // same burst: no notice, refresh
		waitFor(t, "refresh", func() bool { return kv.record(t, key).Exp == t1.Add(vmWaitTTL).Unix() })
		if len(h.notices) != 1 { // the first notice was never read
			t.Fatalf("repeat INVITE sent a notice (%d queued)", len(h.notices))
		}
	})
	t.Run("notice without id records nothing", func(t *testing.T) {
		h, kv := setup(t, true)
		h.x.notifyIDFn = nil // notifyFn returns no event id
		h.invite("+19998887777", "")
		select {
		case <-h.notices:
		case <-time.After(5 * time.Second):
			t.Fatal("no notice")
		}
		time.Sleep(50 * time.Millisecond)
		if kv.record(t, key) != nil {
			t.Fatal("record without an editable notice")
		}
	})
}

func TestVoicemailFilterCommand(t *testing.T) {
	h := newCmdHarness(t, true)
	reply := func(args ...string) string {
		t.Helper()
		h.run(t, "voicemail-filter", args...)
		return h.bot.last()
	}
	if got := reply(); got != "Voicemail filter: off (only has an effect while roster-only calls is on; roster-only calls: off)" {
		t.Fatalf("status: %q", got)
	}
	got := reply("on")
	if !strings.Contains(got, "relies on JMP voicemail transcription being enabled") || !strings.Contains(got, "`!jc voicemail-filter off`") ||
		!strings.Contains(got, "Roster-only calls is off, so this has no effect until you turn it on (`!jc roster-only-calls on`).") {
		t.Fatalf("on: %q", got)
	}
	if !h.x.loginPrefs(h.ul).VoicemailFilter || !callPrefsOf(loginMeta(h.ul)).VoicemailFilter || h.saves != 1 {
		t.Fatalf("not enabled/saved: saves=%d", h.saves)
	}
	h.run(t, "roster-only-calls", "on")
	if got = reply("ON"); strings.Contains(got, "no effect") {
		t.Fatalf("on with roster-only on: %q", got)
	}
	if got = reply("status"); got != "Voicemail filter: on (only has an effect while roster-only calls is on; roster-only calls: on)" {
		t.Fatalf("status: %q", got)
	}
	h.run(t, "sip-status")
	if got = h.bot.last(); !strings.Contains(got, "Roster-only calls: on\nVoicemail filter: on") {
		t.Fatalf("sip-status: %q", got)
	}
	if got = reply("off"); got != "Voicemail from blocked callers opens a chat again." {
		t.Fatalf("off: %q", got)
	}
	if p := h.x.loginPrefs(h.ul); p.VoicemailFilter || !p.RosterOnly {
		t.Fatalf("prefs after off: %+v", p)
	}
	saves := h.saves
	for _, args := range [][]string{{"maybe"}, {"on", "off"}} {
		if got = reply(args...); got != "Usage: `!jc voicemail-filter on|off|status`" {
			t.Fatalf("usage %v: %q", args, got)
		}
	}
	if h.saves != saves {
		t.Fatal("saved on bad usage")
	}
	h.saveE = errors.New("db down")
	if got = reply("on"); got != "Could not save the setting: db down." || h.x.loginPrefs(h.ul).VoicemailFilter {
		t.Fatalf("save failure: %q", got)
	}
	h.saveE = nil
	h.x.enabled = false
	if got = reply("on"); got != "SIP calls are disabled on this bridge (network.calls.enabled)." {
		t.Fatalf("disabled: %q", got)
	}
	fh := h.handler(t, "voicemail-filter")
	if !fh.RequiresLogin || fh.Help.Section != HelpSectionCalls || fh.Help.Args != "<on|off|status>" {
		t.Fatalf("help: %+v", fh.Help)
	}
}

// A caller retries after leaving a voicemail: the stored voicemail is kept, the second voicemail is
// bridged normally, and the first transcription promotes voicemail 1 into the now existing chat.
func TestVoicemailRetryKeepsStoredVoicemail(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.waiting(t, now)
	if r.deliverVoicemail(t).ShouldCreatePortal() {
		t.Fatal("first voicemail not filtered")
	}
	r.ext.noteFilteredCall(context.Background(), r.x.loginID, vmTestNum, "!mgmt:example.com", "$notice2")
	rec := r.kv.record(t, r.key())
	if rec == nil || rec.State != vmStateVoicemail || rec.Notice != "$notice" || rec.MsgID != "vm1" {
		t.Fatalf("stored voicemail overwritten: %+v", rec)
	}
	n := len(*r.got)
	runHandler(t, r.x, `<message type="chat" from="+15559990000@cheogram.com/jmp" id="vm2"><subject>New Voicemail</subject><x xmlns="jabber:x:oob"><url>https://jmp.chat/vm/second.mp3</url></x></message>`)
	if m := (*r.got)[n].(*jabberRemoteMessage); !m.ShouldCreatePortal() {
		t.Fatal("second voicemail must be bridged normally")
	}
	// Transcription 1, portal exists: ShouldCreatePortal is not asked, the pre-handler loads voicemail 1.
	runHandler(t, r.x, testTranscriptionStanza)
	p := (*r.got)[len(*r.got)-2].(*voicemailPromoteEvent)
	if res := p.PreHandleWithResult(context.Background(), nil); res != nil || p.GetID() != "vm1" {
		t.Fatalf("promote into existing chat: res %+v id %q", res, p.GetID())
	}
	r.x.bridgedHook = func(networkid.PortalKey, networkid.MessageID) bool { return true }
	p.PostHandle(context.Background(), &bridgev2.Portal{Portal: &database.Portal{MXID: "!chat:example.com"}})
	if r.kv.record(t, r.key()) != nil {
		t.Fatal("record not deleted")
	}
	// A dead voicemail record is replaced by a new call.
	r.kv.put(t, r.key(), &vmRecord{Notice: "$old", Room: "!m", State: vmStateVoicemail, Exp: now.Unix(), URL: "https://jmp.chat/a.mp3", MsgID: "x"})
	r.ext.noteFilteredCall(context.Background(), r.x.loginID, vmTestNum, "!mgmt:example.com", "$notice3")
	if rec := r.kv.record(t, r.key()); rec == nil || rec.State != vmStateWaiting || rec.Notice != "$notice3" {
		t.Fatalf("dead record not replaced: %+v", rec)
	}
}

// The restore after a failed edit never overwrites a record written meanwhile.
func TestVoicemailRestoreKeepsNewerRecord(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.waiting(t, now)
	r.ext.editFn = func(context.Context, id.RoomID, id.EventID, string) error {
		r.kv.put(t, r.key(), &vmRecord{Notice: "$newer", Room: "!m", State: vmStateWaiting, Exp: now.Add(time.Minute).Unix()})
		return errors.New("no bot")
	}
	if ok, reason := r.ext.filterVoicemail(context.Background(), r.x, vmTestNum, voicemailItem{URL: "https://jmp.chat/vm/abc.mp3", MsgID: "vm1"}); ok || reason != "edit_failed" {
		t.Fatalf("got (%v, %q)", ok, reason)
	}
	if rec := r.kv.record(t, r.key()); rec == nil || rec.Notice != "$newer" {
		t.Fatalf("newer record overwritten: %+v", rec)
	}
}

func TestVoicemailExpirySweep(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	dead := vmKey(r.x.loginID, "+15550000001")
	other := vmKey("other@example.com", "+15550000002")
	alive := vmKey(r.x.loginID, "+15550000003")
	r.kv.put(t, dead, &vmRecord{Notice: "$a", Room: "!m", State: vmStateWaiting, Exp: now.Unix()})
	r.kv.put(t, other, &vmRecord{Notice: "$b", Room: "!m", State: vmStateVoicemail, Exp: now.Add(-time.Hour).Unix()})
	r.kv.put(t, alive, &vmRecord{Notice: "$c", Room: "!m", State: vmStateWaiting, Exp: now.Add(time.Minute).Unix()})
	r.kv.m["jabber_vm_filtered:me@example.com:+1555bad"] = "{"
	r.kv.m["unrelated"] = "x"
	r.ext.noteFilteredCall(context.Background(), r.x.loginID, vmTestNum, "!mgmt:example.com", "$n")
	if r.kv.record(t, dead) != nil || r.kv.record(t, other) != nil || r.kv.record(t, alive) == nil || r.kv.record(t, r.key()) == nil {
		t.Fatalf("sweep result: %v", r.kv.m)
	}
	if _, ok := r.kv.m["jabber_vm_filtered:me@example.com:+1555bad"]; ok {
		t.Fatal("undecodable record kept")
	}
	if _, ok := r.kv.m["unrelated"]; !ok {
		t.Fatal("unrelated key deleted")
	}
	// Throttled: a second write within the hour does not sweep.
	r.kv.put(t, dead, &vmRecord{Notice: "$a", Room: "!m", State: vmStateWaiting, Exp: now.Unix()})
	r.ext.noteFilteredCall(context.Background(), r.x.loginID, "+15550000009", "!mgmt:example.com", "$n")
	if r.kv.record(t, dead) == nil {
		t.Fatal("sweep not throttled")
	}
	// Read paths delete a dead record too.
	r.kv.put(t, r.key(), &vmRecord{Notice: "$a", Room: "!m", State: vmStateWaiting, Exp: now.Unix()})
	r.ext.refreshFilteredCall(r.x.loginID, vmTestNum)
	if r.kv.record(t, r.key()) != nil {
		t.Fatal("refresh kept a dead record")
	}
}

func TestVoicemailPromoteFromMAMAndDisabled(t *testing.T) {
	r := newVMRig(t)
	key := networkid.PortalKey{ID: "+15559990000@cheogram.com", Receiver: r.x.loginID}
	subj := " Voicemail Transcription "
	item := mamResultItem{From: "+15559990000@cheogram.com/x", Body: "hello", Extras: messageExtras{Subject: &subj}}
	r.x.queueMAMVoicemailPromote(context.Background(), key, item, r.x.makeEventSender("+15559990000@cheogram.com"))
	if len(*r.got) != 1 {
		t.Fatalf("MAM transcription queued %d events", len(*r.got))
	}
	if p, ok := (*r.got)[0].(*voicemailPromoteEvent); !ok || p.e164 != vmTestNum {
		t.Fatalf("event = %T", (*r.got)[0])
	}
	other := "Something"
	r.x.queueMAMVoicemailPromote(context.Background(), key, mamResultItem{From: item.From, Body: "hello", Extras: messageExtras{Subject: &other}}, r.x.makeEventSender("x"))
	corr := item
	corr.Extras.Replace = "orig"
	r.x.queueMAMVoicemailPromote(context.Background(), key, corr, r.x.makeEventSender("x"))
	if len(*r.got) != 1 {
		t.Fatal("promote queued for a non-transcription")
	}
	// Calls disabled: no promote on the live path nor from MAM.
	r.ext.enabled = false
	runHandler(t, r.x, testTranscriptionStanza)
	r.x.queueMAMVoicemailPromote(context.Background(), key, item, r.x.makeEventSender("x"))
	for _, e := range (*r.got)[1:] {
		if _, ok := e.(*voicemailPromoteEvent); ok {
			t.Fatal("promote queued with calls disabled")
		}
	}
	if _, ok := r.ext.storedVoicemail(context.Background(), r.x.loginID, vmTestNum); ok {
		t.Fatal("stored voicemail with calls disabled")
	}
}

const vmTestURL = "https://jmp.chat/vm/abc.mp3"

// mamVoicemailItem is the archived copy of the voicemail as Cheogram stores it: the URL as body, the
// subject, no OOB (the MAM parser does not read it).
func mamVoicemailItem(id, archiveID, body string, ts time.Time) mamResultItem {
	subj := "New Voicemail"
	return mamResultItem{From: "+15559990000@cheogram.com/jmp", To: "me@example.com", Type: "chat", StanzaID: id,
		ArchiveID: archiveID, Body: body, Timestamp: ts, Extras: messageExtras{Subject: &subj}}
}

// runCatchUp runs one real MAM catch-up of the number with items as the archive answer and returns the
// events it queued.
func (r *vmRig) runCatchUp(t *testing.T, items ...mamResultItem) []bridgev2.RemoteEvent {
	t.Helper()
	r.x.mamFetchHook = func(context.Context, networkid.PortalKey, string, time.Time, time.Time, int) ([]mamResultItem, error) {
		return items, nil
	}
	n := len(*r.got)
	r.x.mamCatchUpForPortal(context.Background(), context.Background(), "+15559990000@cheogram.com")
	return append([]bridgev2.RemoteEvent(nil), (*r.got)[n:]...)
}

func (r *vmRig) rawRecord() string {
	r.kv.mu.Lock()
	defer r.kv.mu.Unlock()
	return r.kv.m[r.key()]
}

// Production regression (v0.16.0): blocked call, live voicemail filtered, then MAM catch-up queued the
// archived copy (body = URL, same id), which was unmarked and created the room.
func TestVoicemailMAMCopyOfFilteredVoicemail(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.ext.noteFilteredCall(context.Background(), r.x.loginID, vmTestNum, "!mgmt:example.com", "$notice") // blocked call
	if m := r.deliverVoicemail(t); m.ShouldCreatePortal() {
		t.Fatal("live voicemail not filtered")
	}
	stored := r.rawRecord()
	if len(r.editList()) != 1 {
		t.Fatalf("edits = %d", len(r.editList()))
	}
	got := r.runCatchUp(t, mamVoicemailItem("vm1", "S1", vmTestURL, now))
	if len(got) != 1 {
		t.Fatalf("catch-up queued %d events", len(got))
	}
	m := got[0].(*jabberRemoteMessage)
	if m.vm == nil || m.id != "vm1" || m.backfillSource != "mam" || m.vm.URL != vmTestURL {
		t.Fatalf("MAM copy not marked: id %q vm %+v", m.id, m.vm)
	}
	if m.ShouldCreatePortal() {
		t.Fatal("MAM copy of a filtered voicemail created the portal")
	}
	if len(r.editList()) != 1 || r.rawRecord() != stored {
		t.Fatalf("duplicate touched the notice/record: edits %d", len(r.editList()))
	}
	// Matched by the archive stanza-id alone too (copy named differently).
	if m2 := r.runCatchUp(t, mamVoicemailItem("", "S1", vmTestURL, now))[0].(*jabberRemoteMessage); m2.ShouldCreatePortal() {
		t.Fatal("copy matched by stanza-id created the portal")
	}
	// A carbon copy of the same voicemail (delivered to another of our clients) is dropped as well.
	n := len(*r.got)
	runHandler(t, r.x, `<message from="me@example.com"><received xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0"><message xmlns="jabber:client" from="+15559990000@cheogram.com/jmp" to="me@example.com/phone" type="chat" id="vm1"><subject>New Voicemail</subject><body>`+vmTestURL+`</body></message></forwarded></received></message>`)
	if len(*r.got) != n+1 {
		t.Fatalf("carbon queued %d events", len(*r.got)-n)
	}
	if c := (*r.got)[n].(*jabberRemoteMessage); c.vm == nil || !c.vmDeferred || c.ShouldCreatePortal() {
		t.Fatalf("carbon copy not dropped: vm %+v", c.vm)
	}
	if len(r.editList()) != 1 || r.rawRecord() != stored {
		t.Fatal("carbon duplicate touched the notice/record")
	}

	// A MAM copy of a DIFFERENT voicemail (caller left a second one) is bridged normally.
	other := r.runCatchUp(t, mamVoicemailItem("vm2", "S2", "https://jmp.chat/vm/second.mp3", now))
	if len(other) != 1 {
		t.Fatalf("catch-up queued %d events", len(other))
	}
	if o := other[0].(*jabberRemoteMessage); o.vm == nil || !o.ShouldCreatePortal() {
		t.Fatal("different voicemail must be bridged")
	}
	if len(r.editList()) != 1 || r.rawRecord() != stored {
		t.Fatal("different voicemail touched the notice/record")
	}
	// Duplicates are dropped even after the pref was turned off (the voicemail is in the notice).
	r.ext.accounts[r.x.loginID].prefs.VoicemailFilter = false
	if d := r.runCatchUp(t, mamVoicemailItem("vm1", "S1", vmTestURL, now))[0].(*jabberRemoteMessage); d.ShouldCreatePortal() {
		t.Fatal("duplicate bridged with the pref off")
	}
}

// Reverse order: the MAM copy is handled first (filtered, stored from the body URL); the live copy is
// then the duplicate.
func TestVoicemailMAMCopyFirst(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	setVMClock(t, now)
	r := newVMRig(t)
	r.waiting(t, now)
	m := r.runCatchUp(t, mamVoicemailItem("vm1", "S1", vmTestURL, now))[0].(*jabberRemoteMessage)
	if m.ShouldCreatePortal() {
		t.Fatal("MAM copy not filtered")
	}
	rec := r.kv.record(t, r.key())
	if rec == nil || rec.State != vmStateVoicemail || rec.MsgID != "vm1" || rec.StanzaID != "S1" || rec.URL != vmTestURL {
		t.Fatalf("record = %+v", rec)
	}
	if l := r.deliverVoicemail(t); l.ShouldCreatePortal() {
		t.Fatal("live copy after the MAM copy created the portal")
	}
	if len(r.editList()) != 1 {
		t.Fatalf("edits = %d", len(r.editList()))
	}
}

// The live and archived copies get the same bridgev2 message id (with and without an id attribute), so
// after a promotion the row exists under that id and the copy is dropped by the MAM pre-filter
// (mamItemAlreadyBridged: GetFirstPartByID) and bridgev2's id dedupe (handleRemoteMessage:
// GetAllPartsByID -> Ignored); ShouldCreatePortal is not asked then since the room exists.
func TestVoicemailCopiesShareMessageID(t *testing.T) {
	r := newVMRig(t)
	live := r.deliverVoicemail(t)
	if got := r.x.mamItemMessageID(mamVoicemailItem("vm1", "S1", vmTestURL, time.Time{})); got != live.id {
		t.Fatalf("MAM id %q != live id %q", got, live.id)
	}
	n := len(*r.got)
	runHandler(t, r.x, `<message type="chat" from="+15559990000@cheogram.com/jmp"><subject>New Voicemail</subject><body>`+vmTestURL+`</body><x xmlns="jabber:x:oob"><url>`+vmTestURL+`</url></x><stanza-id xmlns="urn:xmpp:sid:0" by="me@example.com" id="S9"/></message>`)
	idless := (*r.got)[n].(*jabberRemoteMessage)
	if got := r.x.mamItemMessageID(mamVoicemailItem("", "S9", vmTestURL, time.Time{})); got != idless.id || idless.vm == nil || idless.vm.MsgID != string(got) {
		t.Fatalf("id-less: MAM id %q, live id %q, vm %+v", got, idless.id, idless.vm)
	}
}
