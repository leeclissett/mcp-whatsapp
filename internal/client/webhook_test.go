package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

type webhookHit struct {
	auth, contentType, body string
}

// newWebhookTestClient returns a client whose webhook posts to a local test
// server for the listed chats, and the channel that server reports hits on.
func newWebhookTestClient(t *testing.T, lidMap map[string]string, chats ...string) (*Client, chan webhookHit) {
	t.Helper()
	hits := make(chan webhookHit, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		hits <- webhookHit{r.Header.Get("Authorization"), r.Header.Get("Content-Type"), string(body)}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	s := newTestStoreWithLIDMap(t, lidMap)
	c := newClientWithStore(t, s)
	cfg := webhookConfig{URL: srv.URL, Token: "test-token", Chats: map[string]struct{}{}}
	for _, chat := range chats {
		cfg.Chats[chat] = struct{}{}
	}
	hook, err := newWebhookSender(cfg, t.Logf)
	if err != nil {
		t.Fatalf("newWebhookSender: %v", err)
	}
	c.webhook = hook
	return c, hits
}

func webhookTextMessage(t *testing.T, c *Client, chat, id, text string, fromMe bool) *events.Message {
	t.Helper()
	jid, err := types.ParseJID(chat)
	if err != nil {
		t.Fatalf("parse jid: %v", err)
	}
	// Seed the chat name so GetChatName never touches the nil whatsmeow client.
	if err := c.store.StoreChat(c.store.ResolveLIDToJID(chat), "Seeded", time.Now()); err != nil {
		t.Fatalf("seed chat: %v", err)
	}
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: jid, Sender: jid, IsFromMe: fromMe},
			ID:            id,
			Timestamp:     time.Date(2026, 12, 11, 10, 30, 0, 0, time.UTC),
		},
		Message: &waProto.Message{Conversation: proto.String(text)},
	}
}

func waitWebhookHit(t *testing.T, hits chan webhookHit) webhookHit {
	t.Helper()
	select {
	case hit := <-hits:
		return hit
	case <-time.After(5 * time.Second):
		t.Fatal("no webhook request arrived")
		return webhookHit{}
	}
}

func assertNoWebhookHit(t *testing.T, hits chan webhookHit) {
	t.Helper()
	select {
	case hit := <-hits:
		t.Fatalf("unexpected webhook request: %s", hit.body)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestWebhookFiresForListedChatWithoutMessageText(t *testing.T) {
	const chat = "447700900123@s.whatsapp.net"
	const secretText = "the parcel arrives at four"
	c, hits := newWebhookTestClient(t, nil, chat)

	c.handleMessage(webhookTextMessage(t, c, chat, "msg-1", secretText, false))

	hit := waitWebhookHit(t, hits)
	if hit.auth != "Bearer test-token" {
		t.Errorf("Authorization = %q, want the bearer token", hit.auth)
	}
	if hit.contentType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", hit.contentType)
	}
	if strings.Contains(hit.body, secretText) {
		t.Errorf("webhook body carries the message text: %s", hit.body)
	}
	var got webhookEvent
	if err := json.Unmarshal([]byte(hit.body), &got); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, hit.body)
	}
	want := webhookEvent{Event: "message", ChatJID: chat, MessageID: "msg-1", Timestamp: "2026-12-11T10:30:00Z"}
	if got != want {
		t.Errorf("event = %+v, want %+v", got, want)
	}
}

func TestWebhookSkipsUnlistedChatsAndOwnMessages(t *testing.T) {
	const listed = "447700900123@s.whatsapp.net"
	const other = "447700900999@s.whatsapp.net"
	c, hits := newWebhookTestClient(t, nil, listed)

	c.handleMessage(webhookTextMessage(t, c, other, "msg-other", "hello", false))
	c.handleMessage(webhookTextMessage(t, c, listed, "msg-mine", "my own reply", true))

	assertNoWebhookHit(t, hits)
}

func TestWebhookEmptyChatListSendsNothing(t *testing.T) {
	const chat = "447700900123@s.whatsapp.net"
	c, hits := newWebhookTestClient(t, nil)

	c.handleMessage(webhookTextMessage(t, c, chat, "msg-1", "hello", false))

	assertNoWebhookHit(t, hits)
}

// A direct chat WhatsApp addresses by LID is selected by its phone-number
// JID, and the event names the phone-number form.
func TestWebhookMatchesLIDChatByPhoneNumberJID(t *testing.T) {
	const phoneJID = "447700000002@s.whatsapp.net"
	c, hits := newWebhookTestClient(t, map[string]string{"99887766": "447700000002"}, phoneJID)

	c.handleMessage(webhookTextMessage(t, c, "99887766@lid", "lid-msg", "hello", false))

	var got webhookEvent
	if err := json.Unmarshal([]byte(waitWebhookHit(t, hits).body), &got); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if got.ChatJID != phoneJID || got.MessageID != "lid-msg" {
		t.Errorf("event = %+v, want chat %s and message lid-msg", got, phoneJID)
	}
}

// With no LID mapping the chat keeps its @lid form; listing that form works.
func TestWebhookMatchesUnresolvedLIDChat(t *testing.T) {
	const lidJID = "55443322@lid"
	c, hits := newWebhookTestClient(t, nil, lidJID)

	c.handleMessage(webhookTextMessage(t, c, lidJID, "lid-only", "hello", false))

	if !strings.Contains(waitWebhookHit(t, hits).body, `"message_id":"lid-only"`) {
		t.Error("webhook did not name the message")
	}
}

func TestWebhookConfigFromEnv(t *testing.T) {
	t.Setenv("WHATSAPP_MCP_WEBHOOK_URL", " https://example.com/hook ")
	t.Setenv("WHATSAPP_MCP_WEBHOOK_TOKEN", " secret ")
	t.Setenv("WHATSAPP_MCP_WEBHOOK_CHATS", " 1@s.whatsapp.net, ,2@g.us,")

	cfg := webhookConfigFromEnv()
	if cfg.URL != "https://example.com/hook" || cfg.Token != "secret" {
		t.Errorf("URL/token not trimmed: %q %q", cfg.URL, cfg.Token)
	}
	if len(cfg.Chats) != 2 {
		t.Fatalf("Chats = %v, want two entries", cfg.Chats)
	}
	for _, chat := range []string{"1@s.whatsapp.net", "2@g.us"} {
		if _, ok := cfg.Chats[chat]; !ok {
			t.Errorf("missing chat %q", chat)
		}
	}
}

func TestNewWebhookSenderValidatesURL(t *testing.T) {
	if hook, err := newWebhookSender(webhookConfig{}, t.Logf); hook != nil || err != nil {
		t.Errorf("unset URL: got (%v, %v), want (nil, nil)", hook, err)
	}
	for _, bad := range []string{"http://example.com/hook", "ftp://example.com", "not a url"} {
		if _, err := newWebhookSender(webhookConfig{URL: bad}, t.Logf); err == nil {
			t.Errorf("URL %q was accepted", bad)
		}
	}
	for _, good := range []string{"https://example.com/hook", "http://127.0.0.1:9/hook", "http://localhost:9/hook"} {
		if _, err := newWebhookSender(webhookConfig{URL: good}, t.Logf); err != nil {
			t.Errorf("URL %q was refused: %v", good, err)
		}
	}
}

// A failure must not echo the URL (it may carry a secret path) or the token.
func TestWebhookPostErrorOmitsURLAndToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	hook, err := newWebhookSender(webhookConfig{URL: srv.URL + "/secret-path", Token: "test-token"}, t.Logf)
	if err != nil {
		t.Fatalf("newWebhookSender: %v", err)
	}

	err = hook.post(context.Background(), webhookEvent{Event: "message", MessageID: "m"})
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("post error = %v, want an HTTP 401 error", err)
	}
	srv.Close()
	err = hook.post(context.Background(), webhookEvent{Event: "message", MessageID: "m"})
	if err == nil {
		t.Fatal("post to a closed server succeeded")
	}
	for _, leak := range []string{"secret-path", "test-token"} {
		if strings.Contains(err.Error(), leak) {
			t.Errorf("error leaks %q: %v", leak, err)
		}
	}
}

// A redirect is not followed: the token belongs to the configured URL only.
func TestWebhookDoesNotFollowRedirects(t *testing.T) {
	followed := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		followed <- struct{}{}
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	hook, err := newWebhookSender(webhookConfig{URL: srv.URL, Token: "test-token"}, t.Logf)
	if err != nil {
		t.Fatalf("newWebhookSender: %v", err)
	}

	if err := hook.post(context.Background(), webhookEvent{Event: "message"}); err == nil {
		t.Error("a redirect answer was treated as success")
	}
	select {
	case <-followed:
		t.Error("the redirect was followed")
	default:
	}
}
