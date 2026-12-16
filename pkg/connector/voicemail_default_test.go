//go:build !sipcalls

package connector

import (
	"testing"
)

// Without the calls extension a voicemail is bridged exactly as before: no filter marker, the portal is
// created, and a transcription queues nothing extra.
func TestVoicemailUnfilteredInDefaultBuild(t *testing.T) {
	x, got := hookClient()
	x.conn = &JabberConnector{}
	runHandler(t, x, testVoicemailStanza)
	if len(*got) != 1 {
		t.Fatalf("queued %d events", len(*got))
	}
	m := (*got)[0].(*jabberRemoteMessage)
	if m.vm != nil || !m.ShouldCreatePortal() || m.oobURL != "https://jmp.chat/vm/abc.mp3" {
		t.Fatalf("voicemail not bridged normally: vm=%v oob=%q", m.vm, m.oobURL)
	}
	if _, known := x.knownMAMSnapshot()["+15559990000@cheogram.com"]; !known {
		t.Fatal("catch-up registration skipped")
	}
	runHandler(t, x, testTranscriptionStanza)
	if len(*got) != 2 {
		t.Fatalf("transcription queued %d events, want 1", len(*got)-1)
	}
	if _, ok := (*got)[1].(*jabberRemoteMessage); !ok {
		t.Fatalf("unexpected event %T", (*got)[1])
	}
}
