package connector

import "testing"

const (
	testVoicemailStanza     = `<message type="chat" from="+15559990000@cheogram.com/jmp" id="vm1"><subject>New Voicemail</subject><x xmlns="jabber:x:oob"><url>https://jmp.chat/vm/abc.mp3</url></x><stanza-id xmlns="urn:xmpp:sid:0" by="me@example.com" id="S1"/></message>`
	testTranscriptionStanza = `<message type="chat" from="+15559990000@cheogram.com" id="tr1"><subject>Voicemail Transcription</subject><body>hello there</body></message>`
)

func TestVoicemailCandidate(t *testing.T) {
	s := func(v string) *string { return &v }
	const num = "+15559990000@cheogram.com"
	const u = "https://jmp.chat/vm/abc.mp3"
	tests := []struct {
		name     string
		from     string
		subject  *string
		body     string
		oob      string
		reaction string
		want     bool
	}{
		{"voicemail", num, s("New Voicemail"), "", u, "", true},
		{"body repeats the url", num, s("New Voicemail"), u, u, "", true},
		{"subject with blanks", num, s(" New Voicemail\n"), "", u, "", true},
		{"url as body only (carbon/MAM copy)", num, s("New Voicemail"), " " + u + "\n", "", "", true},
		{"body text without oob", num, s("New Voicemail"), "call me " + u, "", "", false},
		{"http body without oob", num, s("New Voicemail"), "http://jmp.chat/a.mp3", "", "", false},
		{"no subject", num, nil, "", u, "", false},
		{"other subject", num, s("new voicemail"), "", u, "", false},
		{"transcription subject", num, s("Voicemail Transcription"), "", u, "", false},
		{"no oob", num, s("New Voicemail"), "", "", "", false},
		{"text body", num, s("New Voicemail"), "hello", u, "", false},
		{"reaction", num, s("New Voicemail"), "", u, "x", false},
		{"not cheogram", "bob@example.com", s("New Voicemail"), "", u, "", false},
		{"group mms", "+15559990000,+15559990001@cheogram.com", s("New Voicemail"), "", u, "", false},
		{"short code", "12345@cheogram.com", s("New Voicemail"), "", u, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e164, got, ok := voicemailCandidate(tt.from, tt.subject, tt.body, tt.oob, tt.reaction)
			if ok != tt.want || (ok && (e164 != "+15559990000" || got != u)) {
				t.Fatalf("got (%q, %q, %v), want %v", e164, got, ok, tt.want)
			}
		})
	}
}

func TestTranscriptionCandidate(t *testing.T) {
	s := func(v string) *string { return &v }
	const num = "+15559990000@cheogram.com"
	if e164, ok := transcriptionCandidate(num, s("Voicemail Transcription"), "hi there"); !ok || e164 != "+15559990000" {
		t.Fatalf("got (%q, %v)", e164, ok)
	}
	for name, tc := range map[string]struct {
		from    string
		subject *string
		body    string
	}{
		"no subject":    {num, nil, "hi"},
		"other subject": {num, s("New Voicemail"), "hi"},
		"empty body":    {num, s("Voicemail Transcription"), "  "},
		"not cheogram":  {"bob@example.com", s("Voicemail Transcription"), "hi"},
	} {
		if _, ok := transcriptionCandidate(tc.from, tc.subject, tc.body); ok {
			t.Errorf("%s: accepted", name)
		}
	}
}
