package bridge

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	directive "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	"quasarbridge/internal/wire"
)

// t568: compact INFO log of every frame written to the speaker that can open,
// keep or close the microphone / ring: ShouldListen of AliceResponse and
// DeferredAliceResponse, directives (listen, invalidate_auto_listen, ring
// animation, ...), Push directives and the cloud SpotterValidation verdict.
// Only names and flags are logged: no text, audio or identifiers beyond short
// hashes that match the `request` field of the native_* lines.
// QB_LISTEN_LOG=0|false|off disables it (default on).
type ListenLog struct {
	Device string // «mini2» / «midi»
}

// NewListenLog returns nil when QB_LISTEN_LOG turns the log off.
func NewListenLog(device string) *ListenLog {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("QB_LISTEN_LOG"))) {
	case "0", "false", "off", "no":
		return nil
	}
	return &ListenLog{Device: device}
}

func (n *Native) noteRoute(id, route string) {
	if n != nil && id != "" && route != "" {
		n.routeNote.Store(id, route)
	}
}

func (n *Native) routeOf(id string) string {
	if n == nil {
		return "-"
	}
	if v, ok := n.routeNote.Load(id); ok {
		return v.(string)
	}
	return "-"
}

func directiveNames(ds []*directive.TDirective) string {
	if len(ds) == 0 {
		return ""
	}
	names := make([]string, 0, len(ds))
	for i, d := range ds {
		if i == 12 {
			names = append(names, fmt.Sprintf("+%d", len(ds)-i))
			break
		}
		name := d.GetName()
		if len(name) > 48 {
			name = name[:48]
		}
		if t := d.GetType(); t != "" && t != "client_action" {
			name = t + ":" + name
		}
		names = append(names, name)
	}
	return strings.Join(names, ",")
}

// Frame inspects one server→speaker frame; n may be nil (route «-»).
func (l *ListenLog) Frame(n *Native, data []byte) {
	if l == nil {
		return
	}
	f := wire.Decode(data, wire.ServerToClient)
	if f.Server == nil {
		return
	}
	e := f.Server.GetEvent()
	if e == nil {
		return
	}
	kind := f.Kind()
	var listen string
	var dirs []*directive.TDirective
	var extra []any
	switch {
	case e.GetAliceResponse() != nil:
		r := e.GetAliceResponse()
		listen = fmt.Sprint(r.GetVoiceResponse().GetShouldListen())
		dirs = r.GetResponse().GetDirectives()
		extra = append(extra, "streaming", r.GetResponse().GetIsStreaming())
	case e.GetDeferredAliceResponse() != nil:
		r := e.GetDeferredAliceResponse()
		b := r.GetBaseResponse()
		listen = fmt.Sprint(b.GetShouldListen())
		dirs = b.GetDirectives()
		extra = append(extra, "partial", r.GetResponsePartialNum(), "last", r.GetIsLast())
	case e.GetPush() != nil:
		dirs = e.GetPush().GetDirectives()
		if len(dirs) == 0 {
			return
		}
	case e.GetSpotterValidation() != nil:
		extra = append(extra, "verdict", spotterVerdict(e.GetSpotterValidation()))
	default:
		return
	}
	ref := e.GetHeader().GetRefMessageId()
	attrs := []any{"device", l.Device, "route", n.routeOf(ref), "event", kind, "request", requestTag(ref), "mid", requestTag(e.GetHeader().GetMessageId())}
	if listen != "" {
		attrs = append(attrs, "should_listen", listen)
	}
	if names := directiveNames(dirs); names != "" {
		attrs = append(attrs, "directives", names)
	}
	attrs = append(attrs, extra...)
	slog.Info("listen_cmd", attrs...)
}
