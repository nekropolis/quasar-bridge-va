package bridge

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"quasarbridge/internal/llm"
	"regexp"
	"strings"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	asrcommon "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
	cancellation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/cancel_request"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	continuation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/continue_request"
	ack "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/input_start_ack"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	tts "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_generate"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	"google.golang.org/protobuf/proto"

	"quasarbridge/internal/dialogue"
	"quasarbridge/internal/reply"
	"quasarbridge/internal/sound"
	"quasarbridge/internal/wire"
)

type Resolution struct {
	Route  string
	Answer string
	speech string // Optional TTS text with markup, separate from the displayed answer.
}
type Resolver interface {
	Resolve(context.Context, string) (Resolution, error)
}
type RoutedResolver interface {
	Decide(context.Context, string) RouteDecision
	ResolveDecision(context.Context, string, RouteDecision) (Resolution, error)
}
type FallbackResolver interface {
	Fallback(context.Context, string) (Resolution, error)
}

type nativeRequest struct {
	localFollowRule                 string // follow-up opened after a local-voice answer (patch 0003)
	vaLocalStream                   bool   // t538: our Opus stream — never ShouldListen, the mic opens via listen_url
	vaOpus                          VoiceStream
	vaOpusRule                      string // t584: started answer stream and its rule, played by reply
	vaForce                         bool   // t538: QUASAR_ASR_FORCE_FALLBACK — local answer after Yandex end of speech
	spotter                         string // t515: cloud SpotterValidation verdict (ok/canceled/rejected)
	audioInput                      []byte
	audioInputDone                  bool
	inputWhisper                    bool
	asrFallback                     bool // t532: Yandex ASR упал → локальный STT + наша LLM
	audioDone                       chan struct{} // закрывается, когда колонка закончила отдавать аудио
	afterAnswer                     bool
	streaming                       bool
	listenOnStreamStart             bool
	partial                         uint32
	responseID                      string
	final                           bool
	recognized                      bool
	aggregateSeen                   bool
	aggregateFinalSeen              bool
	header                          *header.TEventHeader
	isText                          bool
	ttsStarted                      bool
	gated                           bool
	input                           []byte
	id                              string
	request                         *request.TAliceRequestProto
	text                            string
	route                           string
	ctx                             context.Context
	cancel                          context.CancelFunc
	started, canceled, local, cloud bool
	stopSpotterCancel               context.CancelFunc
	outputPending                   bool
	cloudFrames                     []cloudFrame
	cloudBufBytes                   int
	continuation                    []byte
	continuationID                  string
	ttsID                           string
	progressTTS                     string
	markedTTS                       bool // <speaker> can produce chained Opus streams.
	audio                           oggSpeech
	audioIsProgress                 bool
	audioStarted                    bool
	audioStream                     uint32
	audioWaiting                    bool
	progressAudioDone               chan struct{}
	soundRequest                    *sound.Request
	soundDirective                  *soundDirective
	soundSealed                     bool
	expires                         *time.Timer
	followUp                        bool
	silent                          bool
	played                          bool
	prevAsked                       bool
	source                          string
	matched                         int
	partials                        int
	partialText                     bool
	cloudAnswered                   bool
	cloudStreaming                  bool
	cloudBytes                      int
	cloudLogged                     bool
	cloudTimer                      *time.Timer
	progressSpeech                  string
	wakeAt                          time.Time // t511: start of this voice request (X-VA-Wake-At for the core)
}

// Short stop words inside the post-reply listen window close it quietly.
var vaStopRE = regexp.MustCompile(`(?i)^\s*(?:алиса[,\s]+)?(?:стоп|хватит|замолчи|помолчи|отмена|отмени|тихо|достаточно)(?:\s+(?:алиса|пожалуйста))?[\s.!?,]*$`)

func vaIsStop(text string) bool { return vaStopRE.MatchString(text) }

type Native struct {
	connectionScope  string
	ctx              context.Context
	cancel           context.CancelFunc
	up, down         Sender
	resolver         Resolver
	mu               sync.Mutex
	listenTurn       *nativeRequest // Most recently accepted input on this speaker connection.
	stopListenAbort  func() bool    // Non-nil only after this turn actually sent ShouldListen.
	serverMu         sync.Mutex     // Orders inbound output and pending response replay.
	requests         map[string]*nativeRequest
	tts              map[string]*nativeRequest
	streams          map[uint32]*nativeRequest
	blocked          map[uint32]*nativeRequest
	cloudStreams     map[uint32]*nativeRequest
	cloudBytes       int
	wg               sync.WaitGroup
	OnRoute          func(id, route string)
	GateText         bool
	ShouldListen     bool
	StopSpotter      string
	DecisionDelay    time.Duration
	ProgressAfter    time.Duration
	ProgressInterval time.Duration
	// listenArmed is set when a local reply asked the speaker to keep listening.
	listenArmed time.Time
	lastAsked   bool
	// Filler drops acknowledgements in the follow-up window. Nil disables it.
	Filler *FollowupFilter
	// Reprompt asks once to repeat an empty follow-up that still had voice activity.
	Reprompt     *FollowupReprompt
	repromptUsed bool
	lastVoice    *nativeRequest
	// CloudFallback replaces an empty, refused or late cloud answer. Nil keeps
	// the upstream refusal-only fallback.
	CloudFallback *CloudFallback
	// Ellipsis skips named keyword rules for a short «а …» just after an answer.
	Ellipsis *EllipsisFollowup
	// LocalVoice speaks answers of selected rules with our TTS (patch 0003).
	LocalVoice *LocalVoice
	dumper     *ttsDumper // t547: диагностика громкости TTS (VA_TTS_DUMP=1)
	// localListen/localFollow*: pending mic opening after a local-voice MP3
	// and the rule kept for the follow-up it opens (patch 0003).
	localListen      *time.Timer
	localFollowRule  string
	localFollowUntil time.Time
	localListenFired time.Time
	lastRequestAt    time.Time
	lastAnswer       time.Time
	// Events records route, cloud and follow-up outcomes. Nil disables it.
	Events *EventSink
	// t537: локальные ответы при сбое облака — сколько ещё идёт, до какого времени
	// звучит ответ, и что сокет Яндекса закрыт (отправка вверх тогда no-op).
	vaLocalBusy atomic.Int32
	vaPlayUntil atomic.Int64
	vaUpLost    atomic.Bool
	routeNote   sync.Map // t568: request id -> route, lock-free for the listen log
}

func NewNative(ctx context.Context, up, down Sender, resolver Resolver) *Native {
	ctx, cancel := context.WithCancel(ctx)
	n := &Native{connectionScope: newID(), ctx: ctx, cancel: cancel, up: up, down: down, resolver: resolver, ShouldListen: true, requests: map[string]*nativeRequest{}, tts: map[string]*nativeRequest{}, streams: map[uint32]*nativeRequest{}, blocked: map[uint32]*nativeRequest{}, cloudStreams: map[uint32]*nativeRequest{}}
	if up != nil { // t537: после обрыва Яндекса колонке отвечаем локально, вверх ничего не шлём
		raw := up
		n.up = func(ctx context.Context, k websocket.MessageType, b []byte) error {
			if n.vaUpLost.Load() {
				return nil
			}
			return raw(ctx, k, b)
		}
	}
	return n
}
func (n *Native) Close() {
	n.cancel()
	n.mu.Lock()
	n.disarmListenLocked()
	n.listenTurn = nil
	for _, p := range n.requests {
		p.canceled = true
		p.cancel()
		p.expires.Stop()
		if p.cloudTimer != nil {
			p.cloudTimer.Stop()
		}
		n.takeCloudLocked(p, false)
	}
	n.mu.Unlock()
	n.wg.Wait()
}
func (n *Native) Client(ctx context.Context, k websocket.MessageType, data []byte) error {
	if err := n.ctx.Err(); err != nil {
		return err
	}
	if k == websocket.MessageBinary {
		n.collectWhisperAudio(data)
	}
	f := wire.Decode(data, wire.ClientToServer)
	if f.Client == nil {
		return n.up(ctx, k, data)
	}
	if sc := f.Client.GetStreamControl(); sc != nil && sc.GetClose() != nil { // конец речи: дальше аудио не копим
		n.markAudioDone(sc.GetStreamId())
	}
	if f.Client.GetEvent() == nil {
		return n.up(ctx, k, data)
	}
	e := f.Client.GetEvent()
	if stat := e.GetRequestStat(); stat != nil {
		kind := "none"
		raw := strings.ToLower(stat.GetError())
		if raw != "" {
			kind = "other"
			if strings.Contains(raw, "timeout") || strings.Contains(raw, "timed out") || strings.Contains(raw, "deadline") {
				kind = "timeout"
			} else if strings.Contains(raw, "cancel") {
				kind = "canceled"
			}
		}
		timestamps := stat.GetTimestamps()
		reported := func(value string) bool { return value != "" && value != "0" }
		n.mu.Lock()
		if q := n.requests[stat.GetRequestMessageId()]; q != nil {
			q.played = true
		}
		if reported(timestamps.GetOnSoundPlayerBeginTime()) || reported(timestamps.GetOnPlayerBegin()) || reported(timestamps.GetOnSoundPlayerEndTime()) || reported(timestamps.GetOnPlayerEnd()) {
			n.lastAnswer = time.Now()
		}
		n.mu.Unlock()
		finished := reported(timestamps.GetOnSoundPlayerEndTime()) || reported(timestamps.GetOnPlayerEnd())
		if finished || kind != "none" {
			n.mu.Lock()
			if p, _ := n.findLocked(&header.TEventHeader{RefMessageId: stat.GetRequestMessageId()}); p != nil && p.stopSpotterCancel != nil {
				p.stopSpotterCancel()
			}
			n.mu.Unlock()
		}
		slog.Info("native_playback_status", "request", requestTag(stat.GetRequestMessageId()), "error_class", kind, "playback_reported", reported(timestamps.GetOnSoundPlayerBeginTime()) || reported(timestamps.GetOnPlayerBegin()), "finished_reported", finished)
	}
	if e.GetMatchedUser() != nil {
		n.mu.Lock()
		q := n.requests[e.GetHeader().GetRefMessageId()]
		if q == nil {
			q = n.lastVoice
		}
		if q != nil && !q.final && !q.started {
			q.matched++
		}
		n.mu.Unlock()
	}
	var req *request.TAliceRequestProto
	switch f.Kind() {
	case "TextInput":
		req = e.GetTextInput()
	case "VoiceInput":
		req = e.GetVoiceInput()
	case "SpeechInput":
		req = e.GetSpeechInput()
	}
	if req != nil && f.Kind() == "TextInput" && strings.TrimSpace(req.GetRequest().GetEvent().GetText()) == "" {
		return n.up(ctx, k, data)
	}
	if req != nil {
		id := e.GetHeader().GetMessageId()
		if id == "" {
			return n.up(ctx, k, data)
		}
		scope := "connection:" + n.connectionScope
		if id := req.GetApplication().GetDeviceId(); id != "" {
			scope = "device:" + id
		} else if id := req.GetApplication().GetUuid(); id != "" {
			scope = "uuid:" + id
		}
		pctx, cancel := context.WithTimeout(dialogue.WithSpeaker(n.ctx, scope), 90*time.Second)
		if tag := req.GetEventSource().GetId(); e.GetVoiceInput() != nil && tag != "" {
			pctx = context.WithValue(pctx, wakewordTagKey{}, tag)
		}
		pctx = reply.WithPolicy(pctx)
		playerState := nativePlaybackState(req)
		pctx = sound.WithPlaybackState(pctx, playerState)
		slog.Info("native_player_state", "request", requestTag(id), "present", playerState.Present, "player_state", playerState.PlayerState, "offset_known", playerState.OffsetKnown, "offset_ms", playerState.OffsetMS, "has_stream", playerState.StreamID != "", "stream_tag", requestTag(playerState.StreamID))
		p := &nativeRequest{id: id, request: proto.Clone(req).(*request.TAliceRequestProto), text: req.GetRequest().GetEvent().GetText(), ctx: pctx, cancel: cancel, wakeAt: time.Now(), outputPending: true}
		p.ctx = sound.WithPlayer(p.ctx, func(ctx context.Context, request sound.Request) error {
			return n.queueSound(ctx, p, request)
		})
		p.header = proto.Clone(e.GetHeader()).(*header.TEventHeader)
		p.isText = f.Kind() == "TextInput"
		p.input = append([]byte{}, data...)
		p.gated = !p.isText || n.GateText

		slog.Info("native_request_shape", "request", requestTag(id), "text_bytes", len(p.text), "event_type", req.GetRequest().GetEvent().GetType().String(), "stream", e.GetHeader().GetStreamId(), "unknown_request_bytes", len(req.ProtoReflect().GetUnknown()), "payload_bytes", len(req.GetRequest().GetEvent().GetPayloadRaw()))
		n.mu.Lock()
		if !p.isText && n.Ellipsis.InWindow(n.lastAnswer, time.Now()) {
			p.afterAnswer = true
		}
		if !p.isText && !n.listenArmed.IsZero() && time.Since(n.listenArmed) < 2*time.Minute {
			p.followUp = true
			p.prevAsked = n.lastAsked
		}
		n.listenArmed = time.Time{}
		_, tagged := pctx.Value(wakewordTagKey{}).(string)
		p.localFollowRule = n.takeLocalFollow(!p.isText, tagged)
		if n.requests[id] != nil {
			n.mu.Unlock()
			cancel()
			return nil
		}
		if len(n.requests) >= 128 {
			n.mu.Unlock()
			cancel()
			return errors.New("too many pending native requests")
		}
		if preparer, ok := n.resolver.(interface {
			Prepare(context.Context) context.Context
		}); ok {
			p.ctx = preparer.Prepare(p.ctx)
		}
		p.expires = time.AfterFunc(90*time.Second, func() {
			n.serverMu.Lock()
			defer n.serverMu.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()
			p.canceled = true
			p.cancel()
			if p.cloudTimer != nil {
				p.cloudTimer.Stop()
			}
			if n.lastVoice == p {
				n.lastVoice = nil
			}
			if n.listenTurn == p {
				n.abortListenLocked(p)
				n.listenTurn = nil
			}
			if len(p.cloudFrames) > 0 || n.hasCloudStreamLocked(p) {
				// Expiry cannot release an orphaned TTS stream to the speaker.
				// Fail this connection closed instead of keeping unbounded tombstones.
				n.cancel()
			}
			n.takeCloudLocked(p, false)
			delete(n.requests, p.id)
			delete(n.tts, p.ttsID)
			delete(n.tts, p.progressTTS)
			for stream, q := range n.blocked {
				if q == p {
					delete(n.blocked, stream)
				}
			}
			for stream, q := range n.streams {
				if q == p {
					delete(n.streams, stream)
				}
			}
		})
		var vaStale []string
		if !p.isText {
			n.lastVoice = p
			if !p.followUp {
				n.repromptUsed = false
			}
			for _, q := range n.requests {
				if q.canceled || q.played || q.cloud || q.silent || !q.local || q.soundRequest != nil || q.soundDirective != nil {
					continue
				}
				q.canceled = true
				q.cancel()
				if q.cloudTimer != nil {
					q.cloudTimer.Stop()
				}
				for _, ttsID := range []string{q.ttsID, q.progressTTS} {
					if ttsID != "" {
						vaStale = append(vaStale, ttsID)
					}
				}
				slog.Info("native_va_interrupt", "request", requestTag(q.id), "by", requestTag(id))
			}
		}
		n.requests[id] = p
		if previous := n.listenTurn; previous != nil && previous.stopSpotterCancel != nil {
			previous.stopSpotterCancel()
		}
		n.disarmListenLocked()
		n.listenTurn = p
		n.mu.Unlock()
		// Отладочный стенд (по умолчанию выключен): форсирует ASR-fallback для живой проверки.
		// t538: не отменяем Яндекс до фразы — ждём его конца речи (AsrResult EndOfUtt),
		// тогда звук уже полный; без EOU — страховка vaForceMaxWait.
		if os.Getenv("QUASAR_ASR_FORCE_FALLBACK") == "1" && !p.isText {
			n.mu.Lock()
			p.vaForce = true
			n.mu.Unlock()
			n.wg.Go(func() {
				t := time.NewTimer(vaForceMaxWait)
				defer t.Stop()
				select {
				case <-t.C:
					n.vaForceFallback(p, "no_eou")
				case <-p.ctx.Done():
				}
			})
		}
		for _, ttsID := range vaStale {
			_ = n.sendCancel(ctx, ttsID)
		}
		if p.gated {
			gated, err := wire.EnableApproval(f)
			if err != nil {
				return err
			}
			if err := n.up(ctx, k, gated); err != nil {
				return err
			}
		}
		// The original input stays local until routing has selected exactly one executor.
		n.maybeResolve(p)
		return nil
	}
	if c := e.GetContinueRequest(); c != nil {
		n.mu.Lock()
		p := n.requestLocked(c.GetRequestMessageId())
		if p != nil && (p.canceled || p.local || (p.gated && p.cloud)) {
			n.mu.Unlock()
			return nil
		}
		if p != nil && !p.cloud {
			if p.continuation != nil {
				n.mu.Unlock()
				return nil
			}
			p.continuation = append([]byte{}, data...)
			p.continuationID = e.GetHeader().GetMessageId()
			n.mu.Unlock()
			n.maybeResolve(p)
			return nil
		}
		n.mu.Unlock()
	}
	if c := e.GetCancelRequest(); c != nil {
		n.mu.Lock()
		p := n.requestLocked(c.GetRequestMessageId())
		ttsID := ""
		if p != nil {
			p.canceled = true
			p.cancel()
			if p.cloudTimer != nil {
				p.cloudTimer.Stop()
			}
			if n.lastVoice == p {
				n.lastVoice = nil
			}
			n.abortListenLocked(p)
			n.takeCloudLocked(p, true)
			ttsID = p.ttsID
		}
		n.mu.Unlock()
		if ttsID != "" {
			_ = n.sendCancel(ctx, ttsID)
		}
	}
	return n.up(ctx, k, data)
}

func (n *Native) requestLocked(id string) *nativeRequest {
	if id == "" {
		return nil
	}
	if p := n.requests[id]; p != nil {
		return p
	}
	var match *nativeRequest
	for _, p := range n.requests {
		if p.request.GetHeader().GetRequestId() == id {
			if match != nil {
				return nil
			}
			match = p
		}
	}
	return match
}

func (n *Native) findLocked(h *header.TEventHeader) (*nativeRequest, bool) {
	if h == nil {
		return nil, false
	}
	ids := []string{h.GetRefMessageId(), h.GetSubRequestRef().GetMessageId(), h.GetSubRequestRef().GetRequestId()}
	for _, id := range ids {
		if p := n.tts[id]; p != nil {
			return p, true
		}
	}
	for _, id := range ids {
		if p := n.requestLocked(id); p != nil {
			return p, false
		}
	}
	return nil, false
}
func (n *Native) Server(ctx context.Context, k websocket.MessageType, data []byte) error {
	n.serverMu.Lock()
	defer n.serverMu.Unlock()
	if err := n.ctx.Err(); err != nil {
		return err
	}
	if held, err := n.holdCloud(wire.Decode(data, wire.ServerToClient), k, data); held || err != nil {
		return err
	}
	return n.server(ctx, k, data)
}

func (n *Native) server(ctx context.Context, k websocket.MessageType, data []byte) error {
	f := wire.Decode(data, wire.ServerToClient)
	// t531: диагностика — чем именно Yandex отказывает (ASR/сессия), иначе в логах только размер кадра
	if f.Kind() == "EventException" || f.Kind() == "Error" || f.Kind() == "GoAway" {
		raw := string(data)
		if len(raw) > 240 {
			raw = raw[:240]
		}
		slog.Warn("native_server_exception", "kind", f.Kind(), "raw", raw)
	}
	// t532/t537: сбой облака (EventException, Error, GoAway): запрос на стадии ASR распознаём
	// локально, запрос, уже ушедший в облако и без ответа, отдаём нашей модели — голосом eugene.
	if (f.Kind() == "EventException" || f.Kind() == "Error" || f.Kind() == "GoAway") && n.vaCloudFailureFrame(f, data) {
		return nil
	}
	if f.Server == nil {
		n.dumpTTSAudio(data) // t547: диагностика громкости TTS (VA_TTS_DUMP=1)
		if len(data) >= 4 {
			n.mu.Lock()
			p := n.streams[binary.BigEndian.Uint32(data)]
			drop := n.blocked[binary.BigEndian.Uint32(data)] != nil || (p != nil && p.canceled)
			if p != nil && (p.streaming || p.markedTTS) && !drop {
				out, err := p.audio.feed(data[4:])
				if err == nil && len(out) > 0 {
					err = n.down(ctx, k, append(binary.BigEndian.AppendUint32(nil, p.audioStream), out...))
				}
				if err != nil {
					p.cancel()
					n.abortListenLocked(p)
				}
				n.mu.Unlock()
				return err
			}
			n.mu.Unlock()
			if drop {
				return nil
			}
		}
		return n.down(ctx, k, data)
	}
	if sc := f.Server.GetStreamControl(); sc != nil {
		n.mu.Lock()
		if n.blocked[uint32(sc.GetStreamId())] != nil {
			if sc.GetClose() != nil {
				delete(n.blocked, uint32(sc.GetStreamId()))
			}
			n.mu.Unlock()
			return nil
		}
		p := n.tts[sc.GetMessageId()]
		if p == nil {
			p = n.streams[uint32(sc.GetStreamId())]
		}
		if sc.GetClose() != nil {
			delete(n.streams, uint32(sc.GetStreamId()))
		}
		original := n.requests[sc.GetMessageId()]
		if p != nil {
			if p.canceled {
				n.mu.Unlock()
				return nil
			}
			if close := sc.GetClose(); close != nil && close.GetReason() != stream.TStreamControl_TActionClose_OK && p.streaming {
				n.abortListenLocked(p)
				p.cancel()
			}
			if (p.streaming || p.markedTTS) && sc.GetClose() != nil {
				if err := p.audio.endSource(); err != nil {
					p.cancel()
					n.abortListenLocked(p)
					n.mu.Unlock()
					return err
				}
				if p.audioIsProgress && sc.GetClose().GetReason() == 0 {
					if tail := p.audio.flushPending(0, 0); len(tail) > 0 {
						if err := n.down(ctx, k, append(binary.BigEndian.AppendUint32(nil, p.audioStream), tail...)); err != nil {
							n.mu.Unlock()
							return err
						}
					}
					if !p.audioWaiting {
						p.audioWaiting = true
						n.waitAudio(p)
						close(p.progressAudioDone)
					}
					n.mu.Unlock()
					return nil
				}
				end := p.audio.finish()
				if err := n.down(ctx, k, append(binary.BigEndian.AppendUint32(nil, p.audioStream), end...)); err != nil {
					n.mu.Unlock()
					return err
				}
				sc.StreamId = int64(p.audioStream)
			}
			sc.MessageId = p.id
			finalSpeech := sc.GetClose() != nil && (!p.streaming || !p.audioIsProgress)
			out, err := f.Marshal()
			if err != nil {
				n.abortListenLocked(p)
				n.mu.Unlock()
				return err
			}
			err = n.down(ctx, k, out)
			if err != nil {
				n.abortListenLocked(p)
			} else if finalSpeech && sc.GetClose().GetReason() == stream.TStreamControl_TActionClose_OK {
				if n.listenTurn == p {
					n.disarmListenLocked()
				}
				reply.Delivered(p.ctx)
			}
			n.mu.Unlock()
			return err
		}
		drop := original != nil && original.local && (original.header.StreamId == nil || sc.GetStreamId() != original.header.GetStreamId())
		n.mu.Unlock()
		if drop {
			return nil
		}
		return n.down(ctx, k, data)
	}
	e := f.Server.GetEvent()
	if e == nil {
		return n.down(ctx, k, data)
	}

	n.mu.Lock()
	if f.Kind() == "TtsSpeak" {
		delete(n.streams, uint32(e.GetHeader().GetStreamId()))
		delete(n.blocked, uint32(e.GetHeader().GetStreamId()))
	}
	p, isTTS := n.findLocked(e.GetHeader())
	if r := e.GetAliceResponse(); r != nil {
		var ds []string
		for _, d := range r.GetResponse().GetDirectives() {
			ds = append(ds, d.GetType()+":"+d.GetName())
		}

		slog.Info("native_cloud_shape", "matched", p != nil, "directives", ds, "cards", len(r.GetResponse().GetCards()), "voice_text_bytes", len(r.GetVoiceResponse().GetOutputSpeech().GetText()))
	}
	if p == nil {
		n.mu.Unlock()
		return n.down(ctx, k, data)
	}
	if isTTS {
		if p.canceled {
			if e.GetTtsSpeak() != nil {
				n.blocked[uint32(e.GetHeader().GetStreamId())] = p
			}
			n.mu.Unlock()
			return nil
		}
		if e.GetEventException() != nil {
			h := e.GetHeader()
			ref := h.GetSubRequestRef()
			current := p.ttsID == h.GetRefMessageId() || p.ttsID == ref.GetMessageId() || p.ttsID == ref.GetRequestId()
			// The progress synthesis can already be finished while its ID is still current.
			if !current || (p.ttsID == p.progressTTS && p.audioWaiting) {
				n.mu.Unlock()
				return nil
			}
			p.canceled = true
			p.cancel()
			n.abortListenLocked(p)
			n.takeCloudLocked(p, true)
		}
		ref := e.GetHeader().GetSubRequestRef()
		progress := p.progressTTS != "" && (e.GetHeader().GetRefMessageId() == p.progressTTS ||
			ref.GetMessageId() == p.progressTTS || ref.GetRequestId() == p.progressTTS)
		e.Header.RefMessageId = p.id
		if ref := e.Header.SubRequestRef; ref != nil {
			ref.MessageId = p.id
			ref.RequestId = p.request.GetHeader().GetRequestId()
		}
		if e.GetTtsSpeak() != nil {
			n.streams[uint32(e.Header.GetStreamId())] = p
			if p.route == "llm" && !progress {
				n.startStopSpotterLocked(p)
			}
			if p.streaming || p.markedTTS {
				if e.GetTtsSpeak().GetFormat() != "audio/opus" {
					p.cancel()
					n.abortListenLocked(p)
					n.mu.Unlock()
					return errors.New("joining speech segments requires Opus")
				}
				p.audioIsProgress = p.ttsID == p.progressTTS
				p.audio.next()
				p.audio.source.discardAudio = p.audioIsProgress && p.progressSpeech == ""
				if p.audioStarted {
					p.audioWaiting = false
					n.mu.Unlock()
					return nil
				}
				p.audioStream = uint32(e.Header.GetStreamId())
				p.audioStarted = true
			}
			slog.Info("native_tts_ready", "request", requestTag(p.id), "format", e.GetTtsSpeak().GetFormat(), "stream", e.Header.GetStreamId())
		}
		n.mu.Unlock()
		out, err := f.Marshal()
		if err != nil {
			return err
		}
		return n.down(ctx, k, out)
	}

	if f.Kind() == "TtsSpeak" || f.Kind() == "AliceResponse" || f.Kind() == "DeferredAliceResponse" {
		if p.cloud && !p.cloudAnswered {
			p.cloudAnswered = true
			if p.cloudTimer != nil {
				p.cloudTimer.Stop()
			}
		}
	}
	if f.Kind() == "TtsSpeak" {
		p.ttsStarted = true
		stream := uint32(e.GetHeader().GetStreamId())
		if n.cloudStreams[stream] == nil && !p.local && !p.canceled {
			n.cloudStreams[stream] = p
		}
		if p.local || p.canceled {
			n.blocked[stream] = p
		}
	}
	if p.local || p.canceled {
		n.mu.Unlock()
		return nil
	}
	if r := e.GetAliceResponse(); r != nil && p.cloud && !p.ttsStarted && canReplaceResponse(r) {
		text := ""
		for _, card := range r.GetResponse().GetCards() {
			text += card.GetText() + " "
		}
		voice := r.GetVoiceResponse().GetOutputSpeech().GetText()
		if strings.TrimSpace(text) == "" {
			text = voice
		}
		// A card can hide a spoken non-answer, so the voice line is checked too.
		refused := n.isRefusal(text) || (strings.TrimSpace(voice) != "" && voice != text && n.isRefusal(voice))
		reason := ""
		if refused && (n.CloudFallback == nil || n.CloudFallback.OnRefusal || !n.CloudFallback.Enabled) {
			reason = "refusal"
		} else if strings.TrimSpace(text) == "" && !r.GetResponse().GetIsStreaming() && len(r.GetResponse().GetDirectives()) == 0 && n.CloudFallback != nil && n.CloudFallback.OnEmpty && n.CloudFallback.allowed(p.text, p.source) {
			reason = "empty"
		}
		if _, ok := n.resolver.(FallbackResolver); ok && reason != "" {
			n.cloudFallbackUnlock(p, reason)
			return nil
		}
	}
	// t529 (#67): модерационный отказ иногда приходит не AliceResponse, а последним DeferredAliceResponse
	// с пустым текстом и без директив. Раньше такой кадр уходил в колонку как «ответ», и локальный fallback
	// не срабатывал. С cloud_gate кадр ещё можно заменить — уводим в локальную модель.
	if d := e.GetDeferredAliceResponse(); d != nil && p.cloud && !p.ttsStarted && d.GetIsLast() {
		base := d.GetBaseResponse()
		empty := strings.TrimSpace(base.GetText()) == "" && len(base.GetDirectives()) == 0
		allowed := n.CloudFallback == nil || (n.CloudFallback.OnRefusal && n.CloudFallback.allowed(p.text, p.source))
		if empty && allowed {
			if _, ok := n.resolver.(FallbackResolver); ok {
				n.cloudFallbackUnlock(p, "deferred_refusal")
				return nil
			}
		}
	}
	if p.cloud && !p.cloudLogged {
		if r := e.GetAliceResponse(); r != nil {
			p.cloudBytes += len(cloudResponseText(r))
			if r.GetResponse().GetIsStreaming() {
				p.cloudStreaming = true
			} else {
				kind := "answer"
				if !canReplaceResponse(r) {
					kind = "directives"
				} else if p.cloudBytes == 0 {
					kind = "empty"
				}
				n.emitCloudLocked(p, kind)
			}
		}
		if d := e.GetDeferredAliceResponse(); d != nil && p.cloudStreaming {
			p.cloudBytes += len(d.GetBaseResponse().GetText())
			if d.GetIsLast() {
				n.emitCloudLocked(p, "streamed")
			}
		}
	}
	emptyFinal, forced := false, false
	switch f.Kind() {
	case "ServerRequestReady":
		slog.Info("native_server_ready", "request", requestTag(p.id))
	case "SpotterValidation":
		p.spotter = spotterVerdict(e.GetSpotterValidation())
		if p.started && p.spotterSilencedLocked() {
			slog.Info("native_spotter_late", "request", requestTag(p.id), "verdict", p.spotter, "route", p.route)
		}
	case "AsrResult":
		asr := e.GetAsrResult()
		if !asr.GetEndOfUtt() {
			p.partials++
			if len(asr.GetRecognition()) > 0 && (asr.GetRecognition()[0].GetNormalized() != "" || len(asr.GetRecognition()[0].GetWords()) > 0) {
				p.partialText = true
			}
		}
		aggregate := asr.GetAggregatedRecognition()
		if aggregate != nil && (!p.aggregateSeen || (aggregate.GetIsFinal() && !p.aggregateFinalSeen)) {
			p.aggregateSeen = true
			p.aggregateFinalSeen = p.aggregateFinalSeen || aggregate.GetIsFinal()
			slog.Info("native_asr_aggregate", "request", requestTag(p.id), "end_of_utt", asr.GetEndOfUtt(), "aggregate_present", true, "aggregate_final", aggregate.GetIsFinal(), "aggregate_index", aggregate.GetIndex(), "aggregate_text_bytes", len(aggregate.GetRecognizedText()))
		}
		if asr.GetEndOfUtt() {
			p.final = true
			slog.Info("native_asr_final", "request", requestTag(p.id), "hypotheses", len(asr.GetRecognition()), "code", asr.GetResponseCode().String(), "aggregate_present", aggregate != nil, "aggregate_final", aggregate.GetIsFinal(), "aggregate_index", aggregate.GetIndex(), "aggregate_text_bytes", len(aggregate.GetRecognizedText()))
		}
		if asr.GetEndOfUtt() && len(asr.GetRecognition()) > 0 {
			r := asr.GetRecognition()[0]
			p.text = r.GetNormalized()
			if p.text == "" {
				var words []string
				for _, w := range r.GetWords() {
					words = append(words, w.GetValue())
				}
				p.text = strings.Join(words, " ")
			}
		}
		if asr.GetEndOfUtt() {
			p.recognized = asr.GetResponseCode() == asrcommon.EAsrResponseCode_OK && strings.TrimSpace(p.text) != ""
		}
		emptyFinal = !p.started && asr.GetEndOfUtt() && asr.GetResponseCode() == asrcommon.EAsrResponseCode_OK && !p.recognized
		forced = p.vaForce && !p.started && asr.GetEndOfUtt()

	}
	n.mu.Unlock()
	if forced && n.vaForceFallback(p, "eou") {
		return n.down(ctx, k, data) // the station still needs Yandex's end of speech
	}
	if emptyFinal {
		if listener, ok := n.resolver.(interface{ EmptyInput(context.Context) }); ok {
			listener.EmptyInput(p.ctx)
		}
	}
	n.maybeResolve(p)
	if err := n.down(ctx, k, data); err != nil {
		return err
	}
	n.captureCloud(p, e)
	return nil
}
func (n *Native) maybeResolve(p *nativeRequest) {
	n.mu.Lock()
	if p.started || p.canceled || (strings.TrimSpace(p.text) == "" && !p.final) {
		n.mu.Unlock()
		return
	}
	p.started = true
	audioInput := p.audioInput
	p.audioInput = nil
	p.audioInputDone = true
	text := p.text
	n.mu.Unlock()
	n.wg.Go(func() {
		if os.Getenv("QUASAR_AUTO_WHISPER") == "1" && strings.TrimSpace(text) != "" && len(audioInput) > 0 {
			inputBytes := len(audioInput)
			pcm, err := decodeWhisperOpus(audioInput)
			audioInput = nil
			if err == nil {
				m := acousticWhisper(pcm)
				n.mu.Lock()
				p.inputWhisper = m.Whisper
				n.mu.Unlock()
				slog.Info("acoustic_whisper", "request", requestTag(p.id), "whisper", m.Whisper, "active_frames", m.Active, "zcr", m.ZCR, "periodicity", m.Periodicity, "voiced_fraction", m.Voiced)
			} else {
				slog.Info("acoustic_whisper_unavailable", "request", requestTag(p.id), "audio_bytes", inputBytes, "reason", err.Error())
			}
		}
		if n.DecisionDelay > 0 {
			select {
			case <-time.After(n.DecisionDelay):
			case <-p.ctx.Done():
				return
			}
		}
		if n.closeFollowUp(p, text) {
			return
		}
		if n.vaSpotterSilence(p) {
			return
		}
		result := Resolution{Route: "yandex"}
		var err error
		if n.resolver != nil && strings.TrimSpace(text) != "" {
			if routed, ok := n.resolver.(RoutedResolver); ok {
				n.mu.Lock()
				afterAnswer := p.afterAnswer
				n.mu.Unlock()
				dctx := p.ctx
				if p.localFollowRule != "" {
					dctx = withVADialog(dctx) // t515: dialog mode — core decides command vs model
				}
				if afterAnswer && n.Ellipsis.IsEllipsis(text) {
					dctx = WithSkipRules(p.ctx, n.Ellipsis.SkipRules)
					slog.Info("native_ellipsis_followup", "request", requestTag(p.id))
				}
				decision := routed.Decide(dctx, text)
				if p.localFollowRule != "" && !vaDialogKeepsDecision(decision) {
					decision.Route, decision.Rule, decision.Source = "llm", p.localFollowRule, "local_voice_followup"
				}
				n.mu.Lock()
				p.source = decision.Source
				if strings.TrimSpace(text) != "" {
					n.repromptUsed = false
				}
				n.mu.Unlock()
				slog.Info("native_route_decision", "request", requestTag(p.id), "route", decision.Route, "source", decision.Source)
				n.noteRoute(p.id, decision.Route)
				stop := func() {}
				// t503: no Alice filler inside a local-voice answer — its TTS raced the
				// MP3 start and cut eugene's first words.
				if decision.Route != "yandex" && decision.Route != "dialogue_stop" && n.ProgressAfter > 0 && !n.LocalVoice.Applies(decision.Rule) {
					p.listenOnStreamStart = true
					stop = n.progress(p)
				}
				rctx := p.ctx
				if !p.wakeAt.IsZero() {
					rctx = llm.WithHeader(rctx, "X-VA-Wake-At", strconv.FormatInt(p.wakeAt.UnixMilli(), 10))
				}
				if n.LocalVoice.Applies(decision.Rule) {
					rctx = llm.WithHeader(rctx, "X-VA-Voice", "male")
				}
				result, err = routed.ResolveDecision(rctx, text, decision)
				if err == nil && result.Route == "llm" && n.LocalVoice.Applies(decision.Rule) {
					n.speakLocal(p, decision.Rule, cmp.Or(result.speech, result.Answer))
				}
				stop()
			} else {
				result, err = n.resolver.Resolve(p.ctx, text)
			}
		}
		if p.ctx.Err() != nil {
			return
		}
		if errors.Is(err, context.Canceled) {
			n.discardStale(p)
			return
		}
		if errors.Is(err, llm.ErrSilent) {
			// t511: the other speaker answers this utterance — close quietly, no error phrase
			n.discardSound(p)
			n.mu.Lock()
			if p.canceled {
				n.mu.Unlock()
				return
			}
			p.local, p.silent, p.route = true, true, "silent"
			n.noteRoute(p.id, "silent")
			n.mu.Unlock()
			slog.Info("native_route", "request", requestTag(p.id), "route", "silent", "reason", "core_silent")
			if p.gated && !p.streaming {
				if err := n.sendCancel(p.ctx, p.id); err != nil {
					return
				}
			}
			if err := n.reply(p, Resolution{}); err != nil {
				slog.Warn("native_reply_failed", "request", requestTag(p.id))
			}
			return
		}
		if err != nil {
			n.discardSound(p)
			if result.Route == "recovery" {
				slog.Warn("native_recovery_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось запланировать аварийное восстановление. Проверьте журнал Quasar Bridge и выполните восстановление по SSH."
			} else if result.Route == "diagnostics" {
				slog.Warn("native_diagnostics_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось изменить сетевой доступ к веб-интерфейсу. Проверьте журнал Quasar Bridge."
			} else if result.Route == "home" {
				result.Answer = "Не удалось подтвердить выполнение команды в умном доме."
			} else if result.Route == "airplay" {
				result.Answer = "Не удалось изменить состояние AirPlay. Проверьте журнал Quasar Bridge."
			} else if result.Route == "music" {
				slog.Warn("native_music_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось включить музыку с этой страницы."
			} else {
				result.Route = "llm"
				result.Answer = "Сейчас не получилось получить ответ локальной модели."
			}
		}
		n.serverMu.Lock()
		n.mu.Lock()
		if p.canceled {
			n.mu.Unlock()
			n.serverMu.Unlock()
			return
		}
		if n.OnRoute != nil {
			n.OnRoute(p.id, result.Route)
		}
		p.route = result.Route
		n.noteRoute(p.id, result.Route)
		p.outputPending = false
		if result.Route == "yandex" {
			if p.streaming {
				// A local player is already open and the cloud request was canceled.
				// Switching executors here would leave two incompatible streams.
				p.canceled = true
				p.cancel()
				n.abortListenLocked(p)
				n.takeCloudLocked(p, true)
				n.cancel()
				n.mu.Unlock()
				n.serverMu.Unlock()
				slog.Warn("native_cloud_route_after_local_stream", "request", requestTag(p.id))
				return
			}
			p.local = false
			p.cloud = true
			frames := n.takeCloudLocked(p, false)
			var err error
			if p.gated {
				control := p.continuation
				if control == nil {
					control, err = n.makeContinue(p)
				}
				if err == nil {
					err = n.up(p.ctx, websocket.MessageBinary, control)
				}
			} else {
				err = n.up(p.ctx, websocket.MessageBinary, p.input)
				if err == nil && p.continuation != nil {
					err = n.up(p.ctx, websocket.MessageBinary, p.continuation)
				}
			}
			if err == nil && n.CloudFallback != nil && n.CloudFallback.TimeoutMS > 0 && n.CloudFallback.allowed(text, p.source) {
				if _, ok := n.resolver.(FallbackResolver); ok {
					p.cloudTimer = time.AfterFunc(time.Duration(n.CloudFallback.TimeoutMS)*time.Millisecond, func() {
						n.mu.Lock()
						if p.cloudAnswered || p.ttsStarted || p.canceled || p.local || p.ctx.Err() != nil {
							n.mu.Unlock()
							return
						}
						n.cloudFallbackUnlock(p, "timeout")
					})
				}
			}
			matched, partials := p.matched, p.partials
			n.mu.Unlock()
			if err == nil {
				err = n.replayCloud(p.ctx, p, frames)
			}
			if err != nil {
				p.cancel()
				n.cancel()
			}
			n.serverMu.Unlock()
			slog.Info("native_route", "request", requestTag(p.id), "route", "yandex", "sent", err == nil, "matched", matched, "partials", partials)
			return
		}
		p.local = true
		n.takeCloudLocked(p, true)
		if !p.streaming {
			p.ttsID = newID()
			n.tts[p.ttsID] = p
		}
		n.mu.Unlock()
		n.serverMu.Unlock()
		slog.Info("native_route", "request", requestTag(p.id), "route", result.Route)
		if result.Route == "dialogue_stop" {
			n.cancelEarlierLocalRequests(p)
		}
		if p.gated && !p.streaming {
			if err := n.sendCancel(p.ctx, p.id); err != nil {
				return
			}
		}
		if err := n.reply(p, result); err != nil {
			p.cancel()
			slog.Warn("native_reply_failed", "request", requestTag(p.id))
		}
	})
}
func (n *Native) sendCancel(ctx context.Context, id string) error {
	m := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: newID()}, Event: &client.TClientMessage_TEvent_CancelRequest{CancelRequest: &cancellation.TCancelRequest{RequestMessageId: id, Reason: &cancellation.TCancelRequest_LocalExecution{LocalExecution: &cancellation.TCancelRequest_TReasonLocalExecution{}}}}}}}
	b, err := (wire.Frame{Client: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.up(ctx, websocket.MessageBinary, b)
}
func (n *Native) reply(p *nativeRequest, result Resolution) error {
	text := result.Answer
	voice := text
	speech := cmp.Or(result.speech, text)
	if result.Route == "llm" {
		voice = speechText(voice)
		speech = speechText(speech)
	}
	silentHome := result.Route == "home" && strings.TrimSpace(speech) == ""
	if silentHome {
		reply.SuppressListening(p.ctx)
	}
	if n.vaTakeOpus(p) {
		return n.vaReplyOpusStream(p, result)
	}
	if p.streaming {
		return n.finishDeferred(p, text, voice, speech, silentHome)
	}
	requestID := p.request.GetHeader().GetRequestId()
	if requestID == "" {
		requestID = p.id
	}
	answer := &response.TAliceResponseProto{Header: &response.TAliceResponseProto_THeader{RequestId: new(requestID), ResponseId: new(newID()), DialogId: new(p.request.GetHeader().GetDialogId()), SequenceNumber: new(p.request.GetHeader().GetSequenceNumber())}, VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new(voice)}, HasVoiceResponse: true}, Response: &response.TAliceResponseProto_TResponse{Cards: []*response.TAliceResponseProto_TResponse_TCard{{Type: "simple_text", Text: new(text), CardId: new(newID())}}}}
	silentPlayback := n.hasSilentPlayback(p) || p.silent || silentHome || result.Route == "dialogue_stop"
	answer.VoiceResponse.ShouldListen = n.ShouldListen && !silentPlayback && reply.ListeningAllowed(p.ctx)
	if answer.VoiceResponse.ShouldListen {
		n.mu.Lock()
		n.lastAsked = strings.Contains(text, "?")
		n.listenArmed = time.Now()
		n.mu.Unlock()
	}
	if silentPlayback {
		answer.VoiceResponse.HasVoiceResponse = false
		answer.VoiceResponse.OutputSpeech.Text = new("")
	}
	answer.Response.Directives = n.takeSound(p)
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_AliceResponse{AliceResponse: answer}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	if !p.gated && !p.cloud {
		if err := n.ack(p); err != nil {
			return err
		}
	}
	if err := n.down(p.ctx, websocket.MessageBinary, b); err != nil {
		return err
	}
	n.captureDelivered(p, text, true, silentPlayback || len(answer.Response.Directives) > 0, true)
	if silentPlayback {
		if silentHome || result.Route == "dialogue_stop" {
			reply.Delivered(p.ctx)
		}
		return nil
	}
	return n.synthesize(p, speech)
}
func (n *Native) synthesize(p *nativeRequest, text string) error {
	if p.inputWhisper {
		text = `<speaker is_whisper="true">` + text
		slog.Info("tts_whisper_enabled", "request", requestTag(p.id))
	}
	if strings.Contains(text, "<speaker") {
		n.mu.Lock()
		p.markedTTS = true
		n.mu.Unlock()
	}
	t := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: p.ttsID}, Event: &client.TClientMessage_TEvent_TtsGenerate{TtsGenerate: &tts.TTtsGenerate{Text: new(text), Lang: new("ru-RU"), Format: new("audio/opus")}}}}}
	b, err := (wire.Frame{Client: t, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.up(p.ctx, websocket.MessageBinary, b)
}
func requestTag(id string) string {
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf("%x", sum[:4])
}

// Quasar uses Yandex TGUID spelling (8-8-8-8), not RFC UUID spelling.
func newID() string {
	return sound.NewStreamID()
}

func (n *Native) makeContinue(p *nativeRequest) ([]byte, error) {
	h := proto.Clone(p.header).(*header.TEventHeader)
	h.MessageId = newID()
	h.RefMessageId = ""
	h.StreamId = nil
	m := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: h, Event: &client.TClientMessage_TEvent_ContinueRequest{ContinueRequest: &continuation.TContinueRequest{RequestMessageId: p.id}}}}}
	return (wire.Frame{Client: m, Prefix: []byte("AAPI")}).Marshal()
}

func (n *Native) ack(p *nativeRequest) error {
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_InputStartAck{InputStartAck: &ack.TInputStartAck{RequestStartTime: uint64(time.Now().UnixMilli())}}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.down(p.ctx, websocket.MessageBinary, b)
}

func canReplaceResponse(r *response.TAliceResponseProto) bool {
	for _, d := range r.GetResponse().GetDirectives() {
		if d.GetType() != "client_action" || d.GetName() != "tts_play_placeholder" {
			return false
		}
	}
	return true
}

func (n *Native) isRefusal(text string) bool {
	if detector, ok := n.resolver.(interface{ IsRefusal(string) bool }); ok {
		return detector.IsRefusal(text)
	}
	return IsRefusal(text)
}

func (n *Native) discardStale(p *nativeRequest) {
	n.mu.Lock()
	p.canceled = true
	p.cancel()
	n.takeCloudLocked(p, true)
	n.mu.Unlock()
	_ = n.sendCancel(n.ctx, p.id)
}
