//go:build sipcalls

package connector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

// Voicemail of roster-filtered callers, sipcalls side (plan: .plans/voicemail-clutter.md; the call-free
// half is voicemail.go). With the login's VoicemailFilter pref on, the blocked-call notice of a rejected
// call is remembered in the bridge KV store, so a voicemail from that caller arriving while no chat
// exists is linked in the notice (edited) instead of opening a chat; a later transcription moves it
// into a chat. The record survives a restart. Every failure falls back to normal bridging.

const (
	vmKeyPrefix = "jabber_vm_filtered:"
	// vmWaitTTL: how long a filtered call waits for its voicemail (max recording 600 s plus processing);
	// every repeat INVITE of the same burst restarts it.
	vmWaitTTL = 30 * time.Minute
	// vmStoredTTL: how long a kept-out voicemail waits for its transcription.
	vmStoredTTL = 24 * time.Hour

	vmStateWaiting   = "waiting"   // filtered call, no voicemail yet
	vmStateVoicemail = "voicemail" // voicemail kept out of chats, linked in the notice

	vmMaxURLLen = 2048
)

// vmNow is the clock of the voicemail records (a var for tests).
var vmNow = time.Now

// vmRecord is the value of a jabber_vm_filtered:<login>:<e164> key (JSON). It holds the voicemail URL:
// never log the value.
type vmRecord struct {
	V      int        `json:"v"`
	Notice id.EventID `json:"notice"`
	Room   id.RoomID  `json:"room"`
	At     int64      `json:"at"`  // unix seconds of the last filtered INVITE (or of the voicemail)
	Exp    int64      `json:"exp"` // unix seconds; the record is dead from then on
	State  string     `json:"state"`
	// The kept-out voicemail (state voicemail only).
	URL      string `json:"url,omitempty"`
	MsgID    string `json:"msg_id,omitempty"`
	IDAttr   string `json:"id_attr,omitempty"`
	StanzaID string `json:"stanza_id,omitempty"`
	OriginID string `json:"origin_id,omitempty"`
	TS       int64  `json:"ts,omitempty"` // unix milliseconds of the original message
}

func (r *vmRecord) live(now time.Time) bool { return r != nil && now.Unix() < r.Exp }

// vmKVStore is the part of the bridge KV store the records use (*database.KVQuery; a map in tests).
// The *WithError variants are used on purpose: KVQuery.Set logs the value on failure, and the value
// holds the voicemail URL.
type vmKVStore interface {
	GetWithError(ctx context.Context, key database.Key) (string, error)
	SetWithError(ctx context.Context, key database.Key, value string) error
	DeleteWithError(ctx context.Context, key database.Key) error
	// listPrefix returns every key/value with the prefix (the expiry sweep).
	listPrefix(ctx context.Context, prefix string) (map[database.Key]string, error)
}

// bridgeKV is the bridge KV store plus the prefix listing bridgev2's KVQuery lacks.
type bridgeKV struct{ *database.KVQuery }

func (b bridgeKV) listPrefix(ctx context.Context, prefix string) (map[database.Key]string, error) {
	// LIKE: '_' in the prefix also matches any character, so the result is filtered by HasPrefix.
	rows, err := b.Query(ctx, `SELECT key, value FROM kv_store WHERE bridge_id = $1 AND key LIKE $2`, b.BridgeID, prefix+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[database.Key]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		if strings.HasPrefix(k, prefix) {
			out[database.Key(k)] = v
		}
	}
	return out, rows.Err()
}

func (x *callsExt) vmStore() vmKVStore {
	if x.vmKV != nil {
		return x.vmKV
	}
	if x.br == nil || x.br.DB == nil || x.br.DB.KV == nil {
		return nil
	}
	return bridgeKV{x.br.DB.KV}
}

// vmSweepEvery bounds the expiry sweep: at most once per interval, run when a new record is written.
const vmSweepEvery = time.Hour

// sweepExpiredVM deletes the dead records of every login (caller holds vmMu). Records are only read
// again when the same number calls or leaves a voicemail, so a waiting record of a caller who never
// did would stay forever; the sweep runs where records are created (one per blocked-call burst), at
// most hourly, one prefix query over a handful of tiny rows. Undecodable values are removed too.
func (x *callsExt) sweepExpiredVM(ctx context.Context, kv vmKVStore, now time.Time) {
	if !x.vmLastSweep.IsZero() && now.Sub(x.vmLastSweep) < vmSweepEvery {
		return
	}
	x.vmLastSweep = now
	all, err := kv.listPrefix(ctx, vmKeyPrefix)
	if err != nil {
		x.log.Debug().Err(err).Msg("Voicemail filter: expiry sweep failed")
		return
	}
	for k, raw := range all {
		var r vmRecord
		if json.Unmarshal([]byte(raw), &r) != nil || !r.live(now) {
			_ = kv.DeleteWithError(ctx, k)
		}
	}
}

// vmKey is the KV key of the record of one caller: jabber_vm_filtered:<login id>:<e164>.
func vmKey(loginID networkid.UserLoginID, e164 string) database.Key {
	return database.Key(vmKeyPrefix + string(loginID) + ":" + e164)
}

// loadVMRecord returns the record (nil when there is none or it does not decode) or a DB error.
func loadVMRecord(ctx context.Context, kv vmKVStore, key database.Key) (*vmRecord, error) {
	raw, err := kv.GetWithError(ctx, key)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && raw == "") {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r vmRecord
	if json.Unmarshal([]byte(raw), &r) != nil {
		return nil, nil
	}
	return &r, nil
}

func saveVMRecord(ctx context.Context, kv vmKVStore, key database.Key, r *vmRecord) error {
	r.V = 1
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return kv.SetWithError(ctx, key, string(raw))
}

// noteFilteredCall records a filtered call whose notice was sent (state waiting). A newer call from the
// same number replaces an older waiting or dead record, never a live kept-out voicemail. Called from the
// notice goroutine, only when the login has VoicemailFilter on.
func (x *callsExt) noteFilteredCall(ctx context.Context, loginID networkid.UserLoginID, e164 string, room id.RoomID, notice id.EventID) {
	if notice == "" || room == "" {
		return // nothing that could be edited later
	}
	kv := x.vmStore()
	if kv == nil {
		return
	}
	now := vmNow()
	key := vmKey(loginID, e164)
	x.vmMu.Lock()
	defer x.vmMu.Unlock()
	x.sweepExpiredVM(ctx, kv, now)
	// A live kept-out voicemail is never replaced (a caller often retries after leaving one): its
	// transcription must still find it. A voicemail of this newer call then finds no waiting record and is
	// bridged normally; the older one is promoted into that chat when its transcription arrives.
	if old, err := loadVMRecord(ctx, kv, key); err != nil || (old.live(now) && old.State == vmStateVoicemail) {
		return
	}
	err := saveVMRecord(ctx, kv, key, &vmRecord{
		Notice: notice, Room: room, At: now.Unix(), Exp: now.Add(vmWaitTTL).Unix(), State: vmStateWaiting,
	})
	if err != nil {
		x.log.Warn().Err(err).Str("login", string(loginID)).Str("from", e164).Msg("Failed to record filtered call for the voicemail filter")
	}
}

// refreshFilteredCall restarts the wait of a live waiting record (repeat INVITE of the same burst).
func (x *callsExt) refreshFilteredCall(loginID networkid.UserLoginID, e164 string) {
	kv := x.vmStore()
	if kv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key := vmKey(loginID, e164)
	now := vmNow()
	x.vmMu.Lock()
	defer x.vmMu.Unlock()
	rec, err := loadVMRecord(ctx, kv, key)
	if err != nil || rec == nil {
		return
	}
	if !rec.live(now) {
		_ = kv.DeleteWithError(ctx, key)
		return
	}
	if rec.State != vmStateWaiting {
		return
	}
	rec.At, rec.Exp = now.Unix(), now.Add(vmWaitTTL).Unix()
	if err := saveVMRecord(ctx, kv, key, rec); err != nil {
		x.log.Debug().Err(err).Str("login", string(loginID)).Str("from", e164).Msg("Failed to refresh filtered call record")
	}
}

// vmFilterInput are the facts the voicemail filter decides on.
type vmFilterInput struct {
	PrefOn       bool      // the login's VoicemailFilter pref
	Record       *vmRecord // the caller's record (nil = none)
	Now          time.Time
	InRoster     bool
	RosterLoaded bool
	PortalExists bool // the number has a chat (Matrix room)
	URL          string
	// Ids of the candidate copy (live, carbon or MAM): matched against a stored voicemail.
	MsgID, StanzaID, OriginID string
}

// sameVoicemail reports whether the candidate is a copy of the voicemail stored in r (same bridgev2
// message id, archive stanza-id or origin-id; empty ids never match).
func (r *vmRecord) sameVoicemail(msgID, stanzaID, originID string) bool {
	eq := func(a, b string) bool { return a != "" && a == b }
	return eq(r.MsgID, msgID) || eq(r.StanzaID, stanzaID) || eq(r.OriginID, originID)
}

// decideVoicemailFilter reports whether a voicemail is kept out of chats: only when every condition
// holds (pref on, a live record of a filtered call still waiting for its voicemail, number known not to
// be in the roster, no chat, a usable URL). Otherwise it returns the first failed condition as reason.
// Exception: another copy (MAM catch-up, carbon, replay) of the voicemail a live record already keeps
// out is always dropped (reason duplicate, nothing changes), whatever the pref and roster say now: the
// voicemail is in the notice and waits for its transcription, and bridging the copy would create the
// very room the filter avoided. A different voicemail with a stored one is bridged normally (not_waiting).
func decideVoicemailFilter(in vmFilterInput) (bool, string) {
	switch {
	case in.PortalExists:
		return false, "portal_exists"
	case in.Record != nil && in.Record.live(in.Now) && in.Record.State == vmStateVoicemail &&
		in.Record.sameVoicemail(in.MsgID, in.StanzaID, in.OriginID):
		return true, vmReasonDuplicate
	case !in.PrefOn:
		return false, "pref_off"
	case in.Record == nil:
		return false, "no_record"
	case !in.Record.live(in.Now):
		return false, "expired"
	case in.Record.State != vmStateWaiting:
		return false, "not_waiting"
	case in.Record.Notice == "" || in.Record.Room == "":
		return false, "no_notice"
	case !in.RosterLoaded:
		return false, "roster_not_loaded"
	case in.InRoster:
		return false, "in_roster"
	case !safeVoicemailURL(in.URL):
		return false, "bad_url"
	}
	return true, ""
}

// safeVoicemailURL accepts an absolute https URL that can be put in a markdown autolink as is.
func safeVoicemailURL(s string) bool {
	if s == "" || len(s) > vmMaxURLLen || strings.ContainsAny(s, " \t\r\n<>\"`") {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil
}

// voicemailActive implements connectorExtension (memory only): the hooks only act while calls are enabled.
func (x *callsExt) voicemailActive() bool { return x.enabled }

// voicemailFilterEnabled implements connectorExtension (memory only).
func (x *callsExt) voicemailFilterEnabled(loginID networkid.UserLoginID) bool {
	if !x.enabled {
		return false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	lc := x.accounts[loginID]
	return lc != nil && lc.prefs.VoicemailFilter
}

// filterVoicemail implements connectorExtension (portal event loop, only while the number has no chat).
// It stores the voicemail in the record first and then edits the notice; a failed edit restores the
// record and reports not filtered (the voicemail is bridged normally, never lost).
func (x *callsExt) filterVoicemail(ctx context.Context, xc *xmppClient, e164 string, vm voicemailItem) (bool, string) {
	if xc == nil || xc.login == nil {
		return false, "no_login"
	}
	kv := x.vmStore()
	if kv == nil {
		return false, "no_store"
	}
	in, loaded := xc.inRoster(cheogramJID(e164))
	now := vmNow()
	key := vmKey(xc.loginID, e164)
	x.vmMu.Lock()
	rec, err := loadVMRecord(ctx, kv, key)
	if err != nil {
		x.vmMu.Unlock()
		x.logFor(ctx).Warn().Err(err).Str("from", e164).Msg("Voicemail filter: failed to read the filtered call record")
		return false, "db_error"
	}
	ok, reason := decideVoicemailFilter(vmFilterInput{
		PrefOn: x.loginPrefs(xc.login).VoicemailFilter, Record: rec, Now: now,
		InRoster: in, RosterLoaded: loaded, URL: vm.URL,
		MsgID: vm.MsgID, StanzaID: vm.StanzaID, OriginID: vm.OriginID,
	})
	if ok && reason == vmReasonDuplicate {
		x.vmMu.Unlock()
		return true, reason // no notice edit, no record change
	}
	if !ok {
		if reason == "expired" {
			_ = kv.DeleteWithError(ctx, key)
		}
		x.vmMu.Unlock()
		return false, reason
	}
	prev := *rec
	rec.State, rec.At, rec.Exp = vmStateVoicemail, now.Unix(), now.Add(vmStoredTTL).Unix()
	rec.URL, rec.MsgID, rec.IDAttr, rec.StanzaID, rec.OriginID = vm.URL, vm.MsgID, vm.IDAttr, vm.StanzaID, vm.OriginID
	if !vm.TS.IsZero() {
		rec.TS = vm.TS.UnixMilli()
	}
	err = saveVMRecord(ctx, kv, key, rec)
	x.vmMu.Unlock()
	if err != nil {
		x.logFor(ctx).Warn().Err(err).Str("from", e164).Msg("Voicemail filter: failed to store the voicemail")
		return false, "db_error"
	}
	if err := x.editNotice(ctx, rec.Room, rec.Notice, x.voicemailNoticeText(e164, vm.URL)); err != nil {
		x.logFor(ctx).Warn().Err(err).Str("from", e164).Msg("Voicemail filter: failed to edit the blocked-call notice, bridging the voicemail")
		x.vmMu.Lock()
		// vmMu was released during the edit: only undo our own write, never a newer record.
		if cur, lerr := loadVMRecord(ctx, kv, key); lerr == nil && cur != nil && cur.State == vmStateVoicemail && cur.MsgID == vm.MsgID {
			if rerr := saveVMRecord(ctx, kv, key, &prev); rerr != nil {
				_ = kv.DeleteWithError(ctx, key) // never leave a "voicemail" record for a bridged voicemail
			}
		}
		x.vmMu.Unlock()
		return false, "edit_failed"
	}
	return true, ""
}

// storedVoicemail implements connectorExtension: the kept-out voicemail of the number, if any.
func (x *callsExt) storedVoicemail(ctx context.Context, loginID networkid.UserLoginID, e164 string) (voicemailItem, bool) {
	kv := x.vmStore()
	if kv == nil || !x.enabled {
		return voicemailItem{}, false
	}
	x.vmMu.Lock()
	defer x.vmMu.Unlock()
	rec, err := loadVMRecord(ctx, kv, vmKey(loginID, e164))
	if err != nil || rec == nil || rec.State != vmStateVoicemail {
		return voicemailItem{}, false
	}
	if !rec.live(vmNow()) {
		_ = kv.DeleteWithError(ctx, vmKey(loginID, e164))
		return voicemailItem{}, false
	}
	vm := voicemailItem{URL: rec.URL, MsgID: rec.MsgID, IDAttr: rec.IDAttr, StanzaID: rec.StanzaID, OriginID: rec.OriginID}
	if rec.TS != 0 {
		vm.TS = time.UnixMilli(rec.TS)
	}
	return vm, true
}

// voicemailPromoted implements connectorExtension: the stored voicemail was bridged into room; delete
// the record and point the notice at the chat.
func (x *callsExt) voicemailPromoted(ctx context.Context, loginID networkid.UserLoginID, e164 string, room id.RoomID) {
	kv := x.vmStore()
	if kv == nil {
		return
	}
	key := vmKey(loginID, e164)
	x.vmMu.Lock()
	rec, err := loadVMRecord(ctx, kv, key)
	if err != nil || rec == nil || rec.State != vmStateVoicemail {
		x.vmMu.Unlock()
		return
	}
	if err := kv.DeleteWithError(ctx, key); err != nil {
		x.logFor(ctx).Warn().Err(err).Str("from", e164).Msg("Voicemail filter: failed to delete the record after moving the voicemail")
	}
	x.vmMu.Unlock()
	if err := x.editNotice(ctx, rec.Room, rec.Notice, x.promotedNoticeText(e164, rec.URL, room)); err != nil {
		x.logFor(ctx).Warn().Err(err).Str("from", e164).Msg("Voicemail filter: failed to edit the blocked-call notice after moving the voicemail")
	}
}

// voicemailNoticeText is the blocked-call notice after a voicemail was kept out of chats.
func (x *callsExt) voicemailNoticeText(e164, voicemailURL string) string {
	prefix := x.commandPrefix()
	return x.filteredNoticeText(e164) + fmt.Sprintf("\n\nThey left a voicemail: <%s>\n"+
		"It was not put into a chat. If JMP sends a transcription, the voicemail moves into a chat with %s; to open that chat now: `%s pm %s`.",
		voicemailURL, e164, prefix, e164)
}

// promotedNoticeText is the blocked-call notice after the voicemail was moved into a chat (the audio
// link is kept).
func (x *callsExt) promotedNoticeText(e164, voicemailURL string, room id.RoomID) string {
	chat := "the chat with " + e164
	if room != "" {
		chat = fmt.Sprintf("[%s](%s)", chat, room.URI().MatrixToURL())
	}
	link := ""
	if safeVoicemailURL(voicemailURL) {
		link = fmt.Sprintf(": <%s>", voicemailURL)
	}
	return x.filteredNoticeText(e164) + "\n\nThey left a voicemail" + link + "\nIt was transcribed and moved into " + chat + "."
}
