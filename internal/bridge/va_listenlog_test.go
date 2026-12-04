package bridge

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	directive "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	"github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/push"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	deferred "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/streaming"
	"quasarbridge/internal/wire"
)

func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func listenFrame(t *testing.T, ev *server.TServerMessage_TEvent) []byte {
	t.Helper()
	b, err := (wire.Frame{Server: &server.TServerMessage{Message: &server.TServerMessage_Event{Event: ev}}, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestListenLogFrames(t *testing.T) {
	buf := captureSlog(t)
	n := &Native{}
	n.noteRoute("req-1", "llm")
	l := &ListenLog{Device: "midi"}

	l.Frame(n, listenFrame(t, &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "m1", RefMessageId: "req-1"},
		Event: &server.TServerMessage_TEvent_AliceResponse{AliceResponse: &response.TAliceResponseProto{
			VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{ShouldListen: true, OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new("секретный текст")}},
			Response:      &response.TAliceResponseProto_TResponse{IsStreaming: true, Directives: []*directive.TDirective{{Type: "client_action", Name: "tts_play_placeholder"}}}}}}))
	l.Frame(n, listenFrame(t, &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "m2", RefMessageId: "req-1"},
		Event: &server.TServerMessage_TEvent_DeferredAliceResponse{DeferredAliceResponse: &deferred.TDeferedAliceResponseProto{ResponsePartialNum: 2, IsLast: true,
			TDeferredResponse: &deferred.TDeferedAliceResponseProto_BaseResponse{BaseResponse: &deferred.TDeferedAliceResponseProto_TBaseResponse{Directives: []*directive.TDirective{invalidateAutoListen()}}}}}}))
	l.Frame(n, listenFrame(t, &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "m3", RefMessageId: "req-1"},
		Event: &server.TServerMessage_TEvent_Push{Push: &push.TPush{Directives: []*directive.TDirective{invalidateAutoListen()}}}}))
	l.Frame(n, listenFrame(t, &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "m4", RefMessageId: "req-1"},
		Event: &server.TServerMessage_TEvent_Push{Push: &push.TPush{}}})) // no directives: silent

	out := buf.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 lines, got %d:\n%s", len(lines), out)
	}
	for _, want := range []string{"msg=listen_cmd", "device=midi", "route=llm", "event=AliceResponse", "should_listen=true", "directives=tts_play_placeholder", "streaming=true"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("line 0 lacks %q: %s", want, lines[0])
		}
	}
	for _, want := range []string{"event=DeferredAliceResponse", "should_listen=false", "directives=invalidate_auto_listen_directive", "last=true", "partial=2"} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("line 1 lacks %q: %s", want, lines[1])
		}
	}
	if !strings.Contains(lines[2], "event=Push") || !strings.Contains(lines[2], "invalidate_auto_listen_directive") {
		t.Errorf("push line: %s", lines[2])
	}
	if strings.Contains(out, "секретный") || strings.Contains(out, "req-1") {
		t.Errorf("leak in log: %s", out)
	}
	t.Log("\n" + out)
}

func TestListenLogDisabledByEnv(t *testing.T) {
	t.Setenv("QB_LISTEN_LOG", "off")
	if NewListenLog("mini2") != nil {
		t.Fatal("not disabled")
	}
	t.Setenv("QB_LISTEN_LOG", "")
	if NewListenLog("mini2") == nil {
		t.Fatal("default must be on")
	}
	var nilLog *ListenLog
	nilLog.Frame(nil, []byte("x")) // must not panic
}
