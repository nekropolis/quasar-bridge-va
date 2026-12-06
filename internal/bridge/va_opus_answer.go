package bridge

// t584: ответ локального голоса (правила «Эй, система», «тёмная сторона», продолжение
// диалога) идёт в колонку потоком речи по мере синтеза ядра (/v1/voice/opus?stream=1),
// а не одним MP3 через audio_play после полного синтеза. Поток речи тот же, что у
// фолбэка t537 (AliceResponse streaming + TtsSpeak audio/opus через n.server), поэтому
// склейка, EOS, «Алиса, стоп» и отмена работают общим кодом. Таймаут — до первого звука;
// микрофон открывается по настоящей длительности, когда поток закончился.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// VoiceStream is a started Ogg/Opus answer: Next returns verified pages as they
// arrive (io.EOF after the EOS page), Duration the audio received so far.
type VoiceStream interface {
	Next() ([][]byte, error)
	Duration() time.Duration
	Close()
}

// vaOpusStall: the core sends a page every ~20 ms while it synthesizes; a longer
// silence means it is stuck — end our segment instead of holding the speaker.
var vaOpusStall = 5 * time.Second

// vaOggParser verifies a mono Ogg/Opus stream page by page.
type vaOggParser struct {
	buf           []byte
	pages         int
	serial        uint32
	granule, skip uint64
	ended         bool
}

func (o *vaOggParser) feed(b []byte) ([][]byte, error) {
	if o.ended && len(b) > 0 {
		return nil, errors.New("data after Ogg EOS")
	}
	if len(o.buf)+len(b) > vaOpusMaxBytes {
		return nil, errors.New("local opus: too large")
	}
	o.buf = append(o.buf, b...)
	var out [][]byte
	for len(o.buf) >= 27 {
		b := o.buf
		if string(b[:4]) != "OggS" || b[4] != 0 {
			return nil, errors.New("invalid Ogg page")
		}
		count := int(b[26])
		if len(b) < 27+count {
			break
		}
		size := 27 + count
		for _, v := range b[27 : 27+count] {
			size += int(v)
		}
		if len(b) < size {
			break
		}
		page := bytes.Clone(b[:size])
		if oggChecksum(page) != binary.LittleEndian.Uint32(page[22:26]) {
			return nil, errors.New("invalid Ogg checksum")
		}
		s := binary.LittleEndian.Uint32(page[14:18])
		if o.pages == 0 {
			head := page[27+count:]
			if page[5]&2 == 0 {
				return nil, errors.New("Ogg stream without BOS")
			}
			if len(head) < 19 || !bytes.HasPrefix(head, []byte("OpusHead")) {
				return nil, errors.New("speech service did not return Ogg/Opus")
			}
			if head[9] != 1 {
				return nil, errors.New("speech service must return mono audio")
			}
			o.serial = s
			o.skip = uint64(binary.LittleEndian.Uint16(head[10:12]))
		} else if s != o.serial {
			return nil, errors.New("several Ogg streams")
		} else if o.ended {
			return nil, errors.New("data after Ogg EOS")
		}
		if g := binary.LittleEndian.Uint64(page[6:14]); g != ^uint64(0) {
			o.granule = g
		}
		o.ended = page[5]&4 != 0
		o.pages++
		out = append(out, page)
		o.buf = o.buf[size:]
	}
	return out, nil
}

func (o *vaOggParser) duration() time.Duration {
	if o.granule <= o.skip {
		return 0
	}
	return time.Duration(o.granule-o.skip) * time.Second / 48000
}

type vaHTTPOpusStream struct {
	body    io.ReadCloser
	cancel  context.CancelFunc
	parser  vaOggParser
	pending [][]byte
	done    bool
	once    sync.Once
	mu      sync.Mutex
	read    []byte
}

func (s *vaHTTPOpusStream) readPages() ([][]byte, error) {
	n, err := s.body.Read(s.read)
	pages, perr := s.parser.feed(s.read[:n])
	if perr != nil {
		return nil, perr
	}
	if errors.Is(err, io.EOF) {
		if !s.parser.ended || len(s.parser.buf) != 0 {
			return pages, errors.New("local opus stream cut before EOS")
		}
		return pages, io.EOF
	}
	if err != nil {
		return pages, errors.New("local opus stream read failed")
	}
	return pages, nil
}

func (s *vaHTTPOpusStream) Next() ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) > 0 {
		out := s.pending
		s.pending = nil
		if s.done {
			return out, io.EOF
		}
		return out, nil
	}
	if s.done {
		return nil, io.EOF
	}
	for {
		stall := time.AfterFunc(vaOpusStall, s.cancel)
		pages, err := s.readPages()
		if !stall.Stop() && err != nil && !errors.Is(err, io.EOF) {
			err = errors.New("local opus stream stalled")
		}
		if errors.Is(err, io.EOF) {
			s.done = true
		}
		if len(pages) > 0 || err != nil {
			return pages, err
		}
	}
}

func (s *vaHTTPOpusStream) Duration() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parser.duration()
}

func (s *vaHTTPOpusStream) Close() {
	s.once.Do(func() {
		s.cancel()
		if s.body != nil {
			s.body.Close()
		}
	})
}

// HTTPOpusStream posts {"text"} to the core's /v1/voice/opus?stream=1. It returns
// once the headers and the first audio page arrived within first; an older core
// answering with the whole file works the same, only later.
func HTTPOpusStream(endpoint, apiKey string) func(context.Context, string, time.Duration) (VoiceStream, error) {
	client := &http.Client{}
	u := endpoint + cmp.Or(map[bool]string{true: "&"}[strings.Contains(endpoint, "?")], "?") + "stream=1"
	return func(ctx context.Context, text string, first time.Duration) (VoiceStream, error) {
		body, err := json.Marshal(map[string]string{"text": text})
		if err != nil {
			return nil, err
		}
		rctx, cancel := context.WithCancel(ctx)
		timer := time.AfterFunc(first, cancel)
		st := &vaHTTPOpusStream{cancel: cancel, read: make([]byte, 16<<10)}
		fail := func(err error) (VoiceStream, error) {
			late := !timer.Stop() && ctx.Err() == nil
			st.Close()
			if late {
				return nil, errors.New("local opus stream: no sound in time")
			}
			return nil, err
		}
		req, err := http.NewRequestWithContext(rctx, http.MethodPost, u, bytes.NewReader(body))
		if err != nil {
			return fail(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		}
		resp, err := client.Do(req)
		if err != nil {
			return fail(errors.New("local opus stream transport failed"))
		}
		st.body = resp.Body
		if resp.StatusCode != http.StatusOK {
			return fail(fmt.Errorf("local opus HTTP %d", resp.StatusCode))
		}
		for st.parser.pages < 3 { // OpusHead, OpusTags and the first sound
			pages, err := st.readPages()
			st.pending = append(st.pending, pages...)
			if errors.Is(err, io.EOF) && st.parser.pages >= 3 {
				st.done = true
				break
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = errors.New("speech service returned too little audio")
				}
				return fail(err)
			}
		}
		if !timer.Stop() {
			return fail(errors.New("late"))
		}
		return st, nil
	}
}

// vaStreamLocal starts the answer stream for p (played later by reply). false:
// nothing started, the caller uses the old path.
func (n *Native) vaStreamLocal(p *nativeRequest, rule, text string, timeout time.Duration, started time.Time) bool {
	st, err := n.LocalVoice.OpusStream(p.ctx, text, timeout)
	ms := time.Since(started).Milliseconds()
	if err != nil {
		slog.Warn("native_local_voice", "request", requestTag(p.id), "rule", rule, "stream", false, "ok", false, "ms", ms, "fallback", "audio_play", "error", err.Error())
		return false
	}
	n.mu.Lock()
	if p.canceled || p.ctx.Err() != nil || p.streaming || p.soundSealed || p.soundRequest != nil || p.vaOpus != nil {
		n.mu.Unlock()
		st.Close()
		return p.ctx.Err() != nil
	}
	p.vaOpus, p.vaOpusRule = st, rule
	n.mu.Unlock()
	context.AfterFunc(p.ctx, st.Close)
	slog.Info("native_local_voice", "request", requestTag(p.id), "rule", rule, "stream", true, "ok", true, "first_ms", ms, "chars", len([]rune(text)))
	return true
}

func (n *Native) vaTakeOpus(p *nativeRequest) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return p.vaOpus != nil && !p.streaming
}

// vaReplyOpusStream answers p with its started stream: one streaming
// AliceResponse, TtsSpeak audio/opus, pages as they come, EOS + Close.
func (n *Native) vaReplyOpusStream(p *nativeRequest, result Resolution) error {
	n.mu.Lock()
	st, rule := p.vaOpus, p.vaOpusRule
	p.vaOpus = nil
	if st == nil || p.canceled || p.ctx.Err() != nil || p.streaming {
		n.mu.Unlock()
		if st != nil {
			st.Close()
		}
		return errors.New("request is not available for local speech")
	}
	defer st.Close()
	p.local = true
	p.streaming = true
	p.vaLocalStream = true
	p.soundSealed = true
	p.responseID = newID()
	if p.ttsID == "" {
		p.ttsID = newID()
	}
	n.tts[p.ttsID] = p
	ttsID, needAck := p.ttsID, !p.gated && !p.cloud
	n.mu.Unlock()
	text := result.Answer
	voice := text
	if result.Route == "llm" {
		voice = speechText(voice)
	}
	if needAck {
		if err := n.ack(p); err != nil {
			return err
		}
	}
	if err := n.vaBeginDeferred(p); err != nil {
		return err
	}
	id := vaNewVoiceStream()
	if err := n.vaInjectSpeak(p, ttsID, id); err != nil {
		return err
	}
	var t0 time.Time
	pages, final := 0, false
	var serr error
	for p.ctx.Err() == nil {
		batch, err := st.Next()
		if len(batch) > 0 {
			if t0.IsZero() {
				t0 = time.Now()
			}
			if ierr := n.vaInjectPages(p, id, batch); ierr != nil {
				return ierr
			}
			pages += len(batch)
			if !final { // the final text right after the first sound, as in t537
				final = true
				if derr := n.deferredPart(p, text, voice, true); derr != nil {
					return derr
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			serr = err
			break
		}
	}
	if err := p.ctx.Err(); err != nil {
		return nil // stopped/canceled: the cancel path closes the speech
	}
	if !final {
		return errors.New("local opus stream without sound")
	}
	if err := n.vaInjectClose(p, ttsID, id); err != nil {
		return err
	}
	dur := st.Duration()
	remaining := max(dur-time.Since(t0), 0)
	n.vaPlayUntil.Store(time.Now().Add(remaining + time.Second).UnixNano())
	if serr != nil {
		slog.Warn("native_local_stream", "request", requestTag(p.id), "stage", "answer_stream", "ok", false, "stream", id, "pages", pages, "audio_ms", dur.Milliseconds(), "error", serr.Error())
		return nil
	}
	if n.LocalVoice.Listen != nil {
		n.scheduleLocalListen(p.id, rule, remaining)
	}
	slog.Info("native_local_stream", "request", requestTag(p.id), "stage", "answer_stream", "ok", true, "stream", id, "pages", pages, "audio_ms", dur.Milliseconds(), "listen_in_ms", remaining.Milliseconds())
	return nil
}
