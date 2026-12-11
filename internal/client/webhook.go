package client

// Outbound webhook for new incoming messages (opt-in).
//
// When WHATSAPP_MCP_WEBHOOK_URL is set, a message that arrives live in one of
// the chats listed in WHATSAPP_MCP_WEBHOOK_CHATS is announced with one JSON
// POST. The body carries identifiers only (chat, message ID, time): message
// text and media never leave through this path, so the receiver reads the
// message through MCP, with MCP's own authentication. Nothing is sent for
// chats that are not listed, for the account's own messages, for history
// sync, or for edits, deletes and poll votes.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	webhookTimeout   = 10 * time.Second
	webhookQueueSize = 64
)

// webhookConfig is the outbound webhook's configuration.
type webhookConfig struct {
	URL   string
	Token string
	Chats map[string]struct{}
}

// webhookConfigFromEnv reads the WHATSAPP_MCP_WEBHOOK_* variables.
func webhookConfigFromEnv() webhookConfig {
	cfg := webhookConfig{
		URL:   strings.TrimSpace(os.Getenv("WHATSAPP_MCP_WEBHOOK_URL")),
		Token: strings.TrimSpace(os.Getenv("WHATSAPP_MCP_WEBHOOK_TOKEN")),
		Chats: map[string]struct{}{},
	}
	for _, chat := range strings.Split(os.Getenv("WHATSAPP_MCP_WEBHOOK_CHATS"), ",") {
		if chat = strings.TrimSpace(chat); chat != "" {
			cfg.Chats[chat] = struct{}{}
		}
	}
	return cfg
}

// validate checks a configured webhook. The URL must be HTTPS unless it is
// loopback, because the request carries a bearer token and chat identifiers.
func (cfg webhookConfig) validate() error {
	u, err := url.Parse(cfg.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("WHATSAPP_MCP_WEBHOOK_URL must be an http(s) URL")
	}
	if u.Scheme != "https" && !webhookLoopbackHost(u.Hostname()) {
		return errors.New("WHATSAPP_MCP_WEBHOOK_URL must use HTTPS unless it is loopback")
	}
	return nil
}

func webhookLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// webhookEvent is the JSON body of one notification.
type webhookEvent struct {
	Event     string `json:"event"`
	ChatJID   string `json:"chat_jid"`
	MessageID string `json:"message_id"`
	Timestamp string `json:"timestamp"`
	IsGroup   bool   `json:"is_group"`
	HasMedia  bool   `json:"has_media"`
}

// webhookSender posts events from a bounded queue on one goroutine, so a slow
// or failing receiver can never hold up message handling.
type webhookSender struct {
	cfg   webhookConfig
	http  *http.Client
	queue chan webhookEvent
	start sync.Once
	warnf func(string, ...any)
}

// newWebhookSender returns nil when no webhook is configured.
func newWebhookSender(cfg webhookConfig, warnf func(string, ...any)) (*webhookSender, error) {
	if cfg.URL == "" {
		return nil, nil
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &webhookSender{
		cfg: cfg,
		http: &http.Client{
			Timeout: webhookTimeout,
			// The token is for the configured URL only: never follow a redirect.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		queue: make(chan webhookEvent, webhookQueueSize),
		warnf: warnf,
	}, nil
}

// wants reports whether any of the given forms of a chat's JID is listed.
func (w *webhookSender) wants(chatJIDs ...string) bool {
	if w == nil {
		return false
	}
	for _, jid := range chatJIDs {
		if _, ok := w.cfg.Chats[jid]; ok {
			return true
		}
	}
	return false
}

// enqueue hands an event to the sending goroutine. It never blocks: when the
// queue is full the event is dropped with a warning.
func (w *webhookSender) enqueue(evt webhookEvent) {
	w.start.Do(func() {
		go func() {
			for e := range w.queue {
				if err := w.post(context.Background(), e); err != nil {
					w.warnf("Webhook for message %s failed: %v", e.MessageID, err)
				}
			}
		}()
	})
	select {
	case w.queue <- evt:
	default:
		w.warnf("Webhook queue is full; dropped the notification for message %s", evt.MessageID)
	}
}

// post sends one event. Errors never include the URL or the token.
func (w *webhookSender) post(ctx context.Context, evt webhookEvent) error {
	body, err := json.Marshal(evt)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, webhookTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return errors.New("build request")
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.Token)
	}
	resp, err := w.http.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err // drop the URL from the message
		}
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("receiver answered HTTP %d", resp.StatusCode)
	}
	return nil
}

// notifyWebhook announces a stored live message when its chat is listed.
// rawChatJID is the chat as WhatsApp addressed it (possibly @lid) and chatJID
// its normalised form; listing either one selects the chat.
func (c *Client) notifyWebhook(rawChatJID, chatJID, messageID string, at time.Time, isFromMe, hasMedia bool) {
	if c.webhook == nil || isFromMe || !c.webhook.wants(chatJID, rawChatJID) {
		return
	}
	c.webhook.enqueue(webhookEvent{
		Event:     "message",
		ChatJID:   chatJID,
		MessageID: messageID,
		Timestamp: at.UTC().Format(time.RFC3339),
		IsGroup:   strings.HasSuffix(chatJID, "@g.us"),
		HasMedia:  hasMedia,
	})
}
