package client

import (
	"testing"

	wmstore "go.mau.fi/whatsmeow/store"

	"github.com/sealjay/mcp-whatsapp/internal/security"
)

// Messages WhatsApp delivers to a linked device only as "unavailable"
// placeholders (business messages among them) are dropped unless whatsmeow
// asks the phone to resend them.
func TestNewWAClientRequestsUnavailableMessagesFromPhone(t *testing.T) {
	wa := newWAClient(&wmstore.Device{}, NewStderrLogger("test", "ERROR", false), &security.Redactor{}, false)
	if !wa.AutomaticMessageRerequestFromPhone {
		t.Fatal("newWAClient: AutomaticMessageRerequestFromPhone = false, want true")
	}
}
