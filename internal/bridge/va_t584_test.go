package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"quasarbridge/internal/llm"
	"quasarbridge/internal/wire"

	"github.com/coder/websocket"
	common "github.com/skrashevich/quasar-go-genproto/proto/alice/megamind/protos/common"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	asr "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result"
	recognition "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
)

func TestVAOggParserFeedsInPieces(t *testing.T) {
	b := vaTestOpus(9, 50)
	var o vaOggParser
	var pages [][]byte
	for i := 0; i < len(b); i += 7 {
		got, err := o.feed(b[i:min(i+7, len(b))])
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, got...)
	}
	if len(pages) != 52 || !o.ended || o.duration() != time.Second || !bytes.Equal(bytes.Join(pages, nil), b) {
		t.Fatalf("pages=%d ended=%v d=%v", len(pages), o.ended, o.duration())
	}
	if _, err := o.feed(vaTestOpus(9, 1)); err == nil {
		t.Fatal("data after EOS accepted")
	}
	bad := bytes.Clone(b)
	bad[40] ^= 1
	if _, err := new(vaOggParser).feed(bad); err == nil {
		t.Fatal("broken CRC accepted")
	}
	stereo := vaTestOpus(5, 3)
	stereo[27+1+9] = 2
	binary.LittleEndian.PutUint32(stereo[22:], 0)
	binary.LittleEndian.PutUint32(stereo[22:], oggChecksum(stereo[:27+1+19]))
	if _, err := new(vaOggParser).feed(stereo); err == nil || !strings.Contains(err.Error(), "mono") {
		t.Fatalf("stereo accepted: %v", err)
	}
}

// vaStreamServer: headers and the first sound at once, the rest after release.
func vaStreamServer(t *testing.T, release <-chan struct{}, tail func(w http.ResponseWriter, rest []byte)) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer k" || r.URL.Query().Get("stream") != "1" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		b := vaTestOpus(3, 40)
		pages, _, _ := vaOggPages(b)
		first := bytes.Join(pages[:4], nil)
		w.Header().Set("Content-Type", "audio/ogg")
		_, _ = w.Write(first)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		tail(w, b[len(first):])
	}))
	t.Cleanup(srv.Close)
	return srv
}

func vaDrain(st VoiceStream) (int, error) {
	n := 0
	for {
		pages, err := st.Next()
		n += len(pages)
		if err != nil {
			return n, err
		}
	}
}

func TestVAHTTPOpusStreamReturnsAtFirstSound(t *testing.T) {
	release := make(chan struct{})
	srv := vaStreamServer(t, release, func(w http.ResponseWriter, rest []byte) { _, _ = w.Write(rest) })
	started := time.Now()
	st, err := HTTPOpusStream(srv.URL, "k")(t.Context(), "привет", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if time.Since(started) > 500*time.Millisecond {
		t.Fatal("waited for the whole answer")
	}
	close(release)
	n, err := vaDrain(st)
	if !errors.Is(err, io.EOF) || n != 42 || st.Duration() != 800*time.Millisecond {
		t.Fatalf("pages=%d err=%v d=%v", n, err, st.Duration())
	}
	if _, err := HTTPOpusStream(srv.URL, "x")(t.Context(), "привет", time.Second); err == nil {
		t.Fatal("auth error expected")
	}
}

func TestVAHTTPOpusStreamOldCoreWholeFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/ogg")
		_, _ = w.Write(vaTestOpus(1, 5))
	}))
	defer srv.Close()
	st, err := HTTPOpusStream(srv.URL, "")(t.Context(), "привет", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := vaDrain(st); !errors.Is(err, io.EOF) || n != 7 {
		t.Fatalf("pages=%d err=%v", n, err)
	}
}

func TestVAHTTPOpusStreamFailures(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(1200 * time.Millisecond):
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	started := time.Now()
	if _, err := HTTPOpusStream(slow.URL, "")(t.Context(), "привет", 150*time.Millisecond); err == nil || !strings.Contains(err.Error(), "in time") {
		t.Fatalf("err=%v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("timeout to the first sound is not honored")
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"synth failed"}`, http.StatusBadGateway)
	}))
	defer bad.Close()
	if _, err := HTTPOpusStream(bad.URL, "")(t.Context(), "привет", time.Second); err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("err=%v", err)
	}
	// cut before EOS and a stalled core end the stream with an error, not a hang
	release := make(chan struct{})
	cut := vaStreamServer(t, release, func(w http.ResponseWriter, rest []byte) { _, _ = w.Write(rest[:len(rest)/2]) })
	st, err := HTTPOpusStream(cut.URL, "k")(t.Context(), "привет", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if _, err := vaDrain(st); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("cut stream: %v", err)
	}
	old := vaOpusStall
	vaOpusStall = 150 * time.Millisecond
	defer func() { vaOpusStall = old }()
	never := make(chan struct{})
	stuck := vaStreamServer(t, never, func(http.ResponseWriter, []byte) {})
	st, err = HTTPOpusStream(stuck.URL, "k")(t.Context(), "привет", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	if _, err := vaDrain(st); err == nil || !strings.Contains(err.Error(), "stalled") || time.Since(started) > 2*time.Second {
		t.Fatalf("stalled stream: %v after %v", err, time.Since(started))
	}
}

type vaFakeStream struct {
	batches [][][]byte
	end     error
	delay   time.Duration
	i       int
	dur     time.Duration
	closed  atomic.Bool
}

func (s *vaFakeStream) Next() ([][]byte, error) {
	time.Sleep(s.delay)
	if s.i >= len(s.batches) {
		return nil, s.end
	}
	b := s.batches[s.i]
	s.i++
	if s.i == len(s.batches) {
		return b, s.end
	}
	return b, nil
}
func (s *vaFakeStream) Duration() time.Duration { return s.dur }
func (s *vaFakeStream) Close()                  { s.closed.Store(true) }

// vaFake: headers + packets audio pages; without eos the last (EOS) page is lost.
func vaFake(packets int, eos bool, end error) *vaFakeStream {
	pages, _, _ := vaOggPages(vaTestOpus(77, packets+1))
	pages = pages[:len(pages)-1]
	if eos {
		pages, _, _ = vaOggPages(vaTestOpus(77, packets))
	}
	s := &vaFakeStream{end: end, delay: 20 * time.Millisecond, dur: time.Duration(packets) * 20 * time.Millisecond}
	s.batches = append(s.batches, pages[:3])
	for i := 3; i < len(pages); i += 10 {
		s.batches = append(s.batches, pages[i:min(i+10, len(pages))])
	}
	return s
}

type vaRig struct {
	n        *Native
	mu       sync.Mutex
	frames   [][]byte
	synths   int
	listened chan time.Time
	ctx      context.Context
}

func vaNewRig(t *testing.T, stream func(context.Context, string, time.Duration) (VoiceStream, error)) *vaRig {
	t.Helper()
	cfg := DefaultRoutingConfig()
	cfg.DefaultRoute = "yandex"
	if err := json.Unmarshal([]byte(`[{"name":"dark_side_to_llm","route":"llm","match":{"contains_any":["тёмную сторону"]}}]`), &cfg.Rules); err != nil {
		t.Fatal(err)
	}
	e := &Engine{LLM: completionFunc(func(context.Context, []llm.Message, bool) (string, error) { return "Всё хорошо", nil })}
	if err := e.SetRouting(cfg); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	r := &vaRig{listened: make(chan time.Time, 4), ctx: ctx}
	up := func(context.Context, websocket.MessageType, []byte) error { return nil }
	down := func(_ context.Context, _ websocket.MessageType, b []byte) error {
		r.mu.Lock()
		r.frames = append(r.frames, bytes.Clone(b))
		r.mu.Unlock()
		return nil
	}
	r.n = NewNative(ctx, up, down, e)
	t.Cleanup(r.n.Close)
	r.n.LocalVoice = &LocalVoice{Enabled: true, Rules: []string{"dark_side_to_llm"}, TimeoutMS: 2000, ListenSlackMS: 1, FollowupS: 5,
		Synth: func(context.Context, string) (SynthResult, error) {
			r.mu.Lock()
			r.synths++
			r.mu.Unlock()
			return SynthResult{URL: "http://192.168.0.151:8091/voice/a.mp3", Duration: 50 * time.Millisecond}, nil
		},
		Listen:     func(context.Context) error { r.listened <- time.Now(); return nil },
		OpusStream: stream}
	return r
}

func (r *vaRig) say(t *testing.T, id, text string) {
	t.Helper()
	req := &request.TAliceRequestProto{Request: &request.TAliceRequestProto_TRequest{Event: &common.TEvent{}}}
	input := &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: id}, Event: &client.TClientMessage_TEvent_VoiceInput{VoiceInput: req}}
	if err := r.n.Client(r.ctx, websocket.MessageBinary, aa(&client.TClientMessage{Message: &client.TClientMessage_Event{Event: input}})); err != nil {
		t.Fatal(err)
	}
	result := &server.TServerMessage_TEvent{Header: &header.TEventHeader{RefMessageId: id},
		Event: &server.TServerMessage_TEvent_AsrResult{AsrResult: &asr.TAsrResult{EndOfUtt: new(true),
			Recognition: []*recognition.TAsrRecognition{{Normalized: new(text)}}}}}
	if err := r.n.Server(r.ctx, websocket.MessageBinary, aa(&server.TServerMessage{Message: &server.TServerMessage_Event{Event: result}})); err != nil {
		t.Fatal(err)
	}
}

func (r *vaRig) snapshot() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.frames...)
}

// vaAnswerStream checks one request's speech: one streaming AliceResponse, one
// TtsSpeak audio/opus on our stream, verified Ogg ending with EOS, Close, the
// final text, no audio_play. Returns the audio pages and when audio started.
func vaAnswerStream(t *testing.T, frames [][]byte, id, answer string) int {
	t.Helper()
	var responses, speaks int
	var streamID uint32
	var audio []byte
	var closed, lastPart bool
	for _, raw := range frames {
		f := wire.Decode(raw, wire.ServerToClient)
		if f.Server == nil {
			if closed || streamID == 0 || binary.BigEndian.Uint32(raw) != streamID {
				t.Fatal("audio outside our open speech stream")
			}
			audio = append(audio, raw[4:]...)
			continue
		}
		if sc := f.Server.GetStreamControl(); sc != nil && sc.GetClose() != nil {
			if sc.GetMessageId() != id || uint32(sc.GetStreamId()) != streamID {
				t.Fatalf("close %q stream %x", sc.GetMessageId(), sc.GetStreamId())
			}
			closed = true
			continue
		}
		e := f.Server.GetEvent()
		if r := e.GetAliceResponse(); r != nil {
			responses++
			if !r.GetResponse().GetIsStreaming() || r.GetVoiceResponse().GetShouldListen() {
				t.Fatal("response must be streaming and must not listen")
			}
		}
		if bytes.Contains(raw, []byte("audio_play")) {
			t.Fatal("audio_play must not be used")
		}
		if s := e.GetTtsSpeak(); s != nil {
			speaks++
			streamID = uint32(e.GetHeader().GetStreamId())
			if s.GetFormat() != "audio/opus" || e.GetHeader().GetRefMessageId() != id || streamID < vaVoiceStreamBase {
				t.Fatalf("tts speak %q ref %q stream %x", s.GetFormat(), e.GetHeader().GetRefMessageId(), streamID)
			}
		}
		if f.Kind() == "DeferredAliceResponse" && strings.Contains(string(raw), answer) {
			if streamID == 0 {
				t.Fatal("final text before the first sound")
			}
			lastPart = true
		}
	}
	if responses != 1 || speaks != 1 || !closed || !lastPart {
		t.Fatalf("responses=%d speaks=%d closed=%v answer_part=%v", responses, speaks, closed, lastPart)
	}
	pages, _, err := vaOggPages(audio)
	if err != nil {
		t.Fatalf("speaker stream: %v", err)
	}
	return len(pages)
}

func TestNativeLocalVoiceStreamsAnswerThenListens(t *testing.T) {
	var fake *vaFakeStream
	var gotText string
	var gotFirst time.Duration
	r := vaNewRig(t, func(_ context.Context, text string, first time.Duration) (VoiceStream, error) {
		gotText, gotFirst = text, first
		fake = vaFake(40, true, io.EOF)
		return fake, nil
	})
	r.say(t, "r1", "переходи на тёмную сторону как дела")
	var at time.Time
	select {
	case at = <-r.listened:
	case <-r.ctx.Done():
		t.Fatal("microphone was not opened after the stream")
	}
	if n := vaAnswerStream(t, r.snapshot(), "r1", "Всё хорошо"); n != 42 {
		t.Fatalf("pages=%d", n)
	}
	if gotText != "Всё хорошо" || gotFirst != 2*time.Second || !fake.closed.Load() {
		t.Fatalf("text=%q first=%v closed=%v", gotText, gotFirst, fake.closed.Load())
	}
	_ = at
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.synths != 0 {
		t.Fatal("MP3 synthesized next to the stream")
	}
}

func TestNativeLocalVoiceListenWaitsForRealDuration(t *testing.T) {
	var t0 time.Time
	r := vaNewRig(t, func(context.Context, string, time.Duration) (VoiceStream, error) {
		s := vaFake(10, true, io.EOF)
		s.dur = 800 * time.Millisecond // longer than delivery (~40 ms)
		t0 = time.Now()
		return s, nil
	})
	r.say(t, "r1", "переходи на тёмную сторону как дела")
	select {
	case at := <-r.listened:
		if d := at.Sub(t0); d < 700*time.Millisecond {
			t.Fatalf("microphone opened %v after the first sound, audio is 800 ms", d)
		}
	case <-r.ctx.Done():
		t.Fatal("microphone was not opened")
	}
}

func TestNativeLocalVoiceStreamNotStartedUsesAudioPlay(t *testing.T) {
	r := vaNewRig(t, func(context.Context, string, time.Duration) (VoiceStream, error) {
		return nil, errors.New("local opus HTTP 502")
	})
	r.say(t, "r1", "переходи на тёмную сторону как дела")
	vaWait(t, "audio_play answer", func() bool {
		return bytes.Contains(bytes.Join(r.snapshot(), nil), []byte("audio_play"))
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.synths != 1 {
		t.Fatalf("synths=%d", r.synths)
	}
}

func TestNativeLocalVoiceStreamBrokenMidSpeechClosesSpeech(t *testing.T) {
	var fake *vaFakeStream
	r := vaNewRig(t, func(context.Context, string, time.Duration) (VoiceStream, error) {
		fake = vaFake(30, false, errors.New("local opus stream stalled"))
		return fake, nil
	})
	r.say(t, "r1", "переходи на тёмную сторону как дела")
	vaWait(t, "speech closed", func() bool {
		for _, raw := range r.snapshot() {
			if sc := wire.Decode(raw, wire.ServerToClient).Server.GetStreamControl(); sc != nil && sc.GetClose() != nil {
				return true
			}
		}
		return false
	})
	if n := vaAnswerStream(t, r.snapshot(), "r1", "Всё хорошо"); n < 30 {
		t.Fatalf("pages=%d", n) // EOS added by the joiner: the speaker does not hang
	}
	select {
	case <-r.listened:
		t.Fatal("microphone opened after a broken answer")
	case <-time.After(300 * time.Millisecond):
	}
	if !fake.closed.Load() {
		t.Fatal("stream not closed")
	}
}

func TestNativeLocalVoiceStreamCanceledMidSpeech(t *testing.T) {
	var fake *vaFakeStream
	r := vaNewRig(t, func(context.Context, string, time.Duration) (VoiceStream, error) {
		fake = vaFake(200, true, io.EOF)
		fake.delay = 30 * time.Millisecond
		return fake, nil
	})
	r.say(t, "r1", "переходи на тёмную сторону как дела")
	vaWait(t, "first sound", func() bool {
		for _, raw := range r.snapshot() {
			if wire.Decode(raw, wire.ServerToClient).Server == nil {
				return true
			}
		}
		return false
	})
	r.n.mu.Lock()
	p := r.n.requests["r1"]
	r.n.mu.Unlock()
	if p == nil {
		t.Fatal("request gone")
	}
	p.cancel() // «Алиса, стоп» / new request
	vaWait(t, "stream closed", fake.closed.Load)
	select {
	case <-r.listened:
		t.Fatal("microphone opened after a canceled answer")
	case <-time.After(300 * time.Millisecond):
	}
}
