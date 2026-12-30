/*
FILE: internal/twime/session.go

DESCRIPTION:
TWIME session layer (spec §3, FAQ §4): one TCP connection per login,
Establish/EstablishmentAck handshake, bidirectional Sequence heartbeats,
Terminate handshake, server-side sequence numbering of application
messages with RetransmitRequest/Retransmission recovery, FloodReject-
driven pacing. Everything above the session layer — what an order
response means for the consumer's order book — is the caller's
(forts/) business: application frames are handed to Handler as they
arrive, already decoded to the byte slice, with their sequence number.

PROTOCOL FACTS THE CODE RELIES ON (spectra_twime_en.pdf, doc 9.9.0):
  - Frame = 8-byte SBE header + BlockLength bytes; no length prefix.
  - Establish must reach the gateway within 10 s of the TCP connect;
    Establish retries and TCP connects no more often than once a second
    (EstablishmentReject.TooFastReconnect otherwise).
  - KeepaliveInterval is negotiated per direction: the client promises
    to send SOMETHING (any message) within its interval or gets
    Terminate(MissedHeartbeat) after 1–2 intervals; the server promises
    to send something within the interval returned in EstablishmentAck.
    At most 3 heartbeats per second, recommended spacing >= 600 ms.
  - Client heartbeats are Sequence with NextSeqNo = NullUint64; server
    heartbeats carry the next application sequence number.
  - Only server-to-client APPLICATION messages (template >= 6000) are
    numbered, starting from EstablishmentAck.NextSeqNo; session-layer
    frames (FloodReject, SessionReject, BusinessMessageReject, ...) are
    not numbered and can never be recovered.
  - RetransmitRequest fetches at most 10 messages on the transactional
    gateway; the Retransmission header arrives about one second later,
    followed by exactly Count application frames; the server sends no
    live messages while a retransmission is in progress.
  - Terminate is a handshake: the initiator waits for the peer's
    Terminate before closing TCP (an early close loses in-flight
    execution reports). The server closes TCP after its own Terminate.
  - Trading messages are budgeted per fixed second (30 x performance
    units); FloodReject.PenaltyRemain is microseconds.

CONCURRENCY:
  - readLoop is the only reader of the socket and the only writer of the
    inbound sequence state; Handler runs on it and must not block.
  - keepaliveLoop owns the heartbeat timer and the server-silence check.
  - Every socket write goes through writeLockedContext under writeMu.
  - Send/TrySend reserve before writeMu and confirm under writeMu.
    A paced caller never holds the write lock while waiting for capacity.
  - done is closed exactly once (closeOnce); Err() is stable after that.
*/
package twime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tonymontanov/go-moex/internal/moexlog"
	"github.com/tonymontanov/go-moex/internal/moexmet"
	"github.com/tonymontanov/go-moex/internal/sbe"
)

// Protocol constants from the spec.
const (
	// DefaultKeepaliveInterval — client-side promise sent in Establish.
	DefaultKeepaliveInterval = 10 * time.Second
	// DefaultDialTimeout — TCP connect timeout.
	DefaultDialTimeout = 5 * time.Second
	// DefaultEstablishTimeout — wait for EstablishmentAck/Reject. Keep it
	// below the gateway's own 10 s Establish deadline.
	DefaultEstablishTimeout = 5 * time.Second
	// DefaultRecoveryTimeout bounds each request through its retransmission
	// header and each subsequent reply, independently of heartbeats.
	DefaultRecoveryTimeout = 5 * time.Second
	// MinReconnectInterval — the gateway rejects Establish and TCP
	// connects that come sooner than one second after the previous one.
	MinReconnectInterval = time.Second
	// MaxRetransmitCount — messages per RetransmitRequest on the
	// transactional gateway (the recovery gateway allows 1000).
	MaxRetransmitCount = 10
	// MinHeartbeatSpacing — recommended minimum between client heartbeats
	// (hard limit: 3 per second → Terminate(TooFastClient)).
	MinHeartbeatSpacing = 600 * time.Millisecond
	// DefaultMaxRecoverMessages bounds one verified interval, independently
	// of the number of frames per request or the absolute server cursor.
	DefaultMaxRecoverMessages = 1000
)

var (
	// ErrClosing — Terminate has started and the command was not written.
	ErrClosing = errors.New("twime: session closing")
	// ErrClosed — session is closed (Close called or peer went away).
	ErrClosed = errors.New("twime: session closed")
	// ErrServerSilent — nothing from the gateway for two server keepalive
	// intervals; the TCP connection is considered dead.
	ErrServerSilent = errors.New("twime: server silent for two keepalive intervals")
	// ErrRecovering — TrySend refused because a retransmission is in
	// progress (the spec forbids sending during recovery).
	ErrRecovering = errors.New("twime: sequence recovery in progress")
	// ErrRecovery — непрерывность ответов не подтверждена.
	ErrRecovery        = errors.New("twime: incomplete sequence recovery")
	errRecoveryTimeout = fmt.Errorf("%w: progress timeout", ErrRecovery)
	// ErrBudgetMismatch means the bound budget cannot be used for this login or rate.
	ErrBudgetMismatch = errors.New("twime: trading budget does not match login or rate")
	// ErrTradingRateOutOfRange means the requested pacer window exceeds the SDK limit.
	ErrTradingRateOutOfRange = fmt.Errorf("twime: trading rate exceeds %d messages per second", maxTradingRate)
	// ErrCredentialsTooLong — Credentials exceeds String20.
	ErrCredentialsTooLong = errors.New("twime: credentials longer than 20 bytes")
	// ErrKeepaliveOutOfRange — KeepaliveInterval outside 1..60 s.
	ErrKeepaliveOutOfRange = errors.New("twime: keepalive interval must be within 1s..60s")
)

// EstablishError — the gateway answered Establish with EstablishmentReject.
type EstablishError struct {
	Code EstablishmentRejectCode
}

func (e *EstablishError) Error() string {
	return fmt.Sprintf("twime: establish rejected: %s (%d)", e.Code, uint8(e.Code))
}

// RecoveryStartError retains the validated login position when recovery
// fails before Dial can return a session.
type RecoveryStartError struct {
	ServerNext uint64
	cause      error
}

func (e *RecoveryStartError) Error() string { return e.cause.Error() }
func (e *RecoveryStartError) Unwrap() error { return e.cause }

// TerminateError — the gateway ended the session with Terminate.
type TerminateError struct {
	Code TerminationCode
}

func (e *TerminateError) Error() string {
	return fmt.Sprintf("twime: terminated by server: %s (%d)", e.Code, uint8(e.Code))
}

// ProtocolError — an unexpected frame where the spec allows only
// specific ones (e.g. during Establish).
type ProtocolError struct {
	Template uint16
	Phase    string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("twime: unexpected %s(%d) during %s", TemplateName(e.Template), e.Template, e.Phase)
}

// BudgetError reports a temporary refusal before Write. This includes
// FloodReject penalties, even for cancellations.
type BudgetError struct {
	Wait time.Duration
}

func (e *BudgetError) Error() string {
	return fmt.Sprintf("twime: trading budget exhausted, retry in %v", e.Wait)
}

// Handler receives every application-layer frame and the three
// unnumbered rejects (FloodReject, SessionReject, BusinessMessageReject)
// in arrival order, on the session's read goroutine. Frame.Body aliases
// the read buffer: decode or copy before returning, never retain.
// Не ждать Send или Recovered в обработчике. Восстановление завершается после его возврата.
type Handler func(Frame)

// ErrSendRevoked means the local guard refused the batch before Write.
var ErrSendRevoked = errors.New("twime: send permission revoked")

// SendGuard atomically consumes a one-shot permit or refuses a trading
// frame. It must serialize the check with revocation, never block or call
// back into the session. A granted permit is never reused, even if a
// subsequent frame causes the entire batch to be abandoned.
type SendGuard func(ctx context.Context, template uint16, clOrdID uint64) bool

// Config — session parameters.
type Config struct {
	Journal   *Journal
	SendGuard SendGuard
	// Addr — host:port of the transactional gateway.
	Addr string
	// Credentials — TWIME login (Establish.Credentials, String20). There
	// is no password: the gateway authenticates login + source IP.
	Credentials string
	// KeepaliveInterval — the client's promise; 1s..60s. Default 10s.
	KeepaliveInterval time.Duration
	// DialTimeout / EstablishTimeout — see Default*.
	DialTimeout      time.Duration
	EstablishTimeout time.Duration
	// RecoveryTimeout bounds inactivity during replay. Non-positive values use the default.
	RecoveryTimeout time.Duration
	// TradingRate — trading messages per second the login is allowed
	// (30 per performance unit). Default DefaultTradingRate.
	TradingRate int
	// NextSeqNo — next server sequence number expected from a previous
	// session of the same login (Session.NextSeqNo of the old session).
	// Zero = fresh start, no recovery. If the gateway's NextSeqNo is
	// larger, Dial requests the missed application messages before
	// admitting any Send.
	NextSeqNo uint64
	// PreviousServerNext optionally fences a reset into an unfinished gap
	// on reconnect. Use the server position from SequenceState, not Applied+1.
	PreviousServerNext uint64
	// MaxRecoverMessages can lower the recovery limit. Negative disables it.
	MaxRecoverMessages int
	historyOnly        bool // no automatic recovery on a pinned history reader
	// Apply replaces Handler for numbered replies. Return nil only after
	// successful application. An error terminates the session at this reply.
	// Handler still receives unnumbered rejects.
	Apply func(Application) error
	// OnApplication receives decoded replies in automatic mode (no Apply).
	// A normal return implies success, as with the raw Handler.
	OnApplication func(Application)
	// Handler receives unnumbered rejects and, by default, raw replies.
	Handler Handler
	Logger  moexlog.Logger
	Metrics moexmet.CounterFactory
	// Dialer — optional replacement for net.Dialer (tests, proxies).
	Dialer func(ctx context.Context, addr string) (net.Conn, error)
}

func (c Config) withDefaults() Config {
	if c.KeepaliveInterval == 0 {
		c.KeepaliveInterval = DefaultKeepaliveInterval
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = DefaultDialTimeout
	}
	if c.EstablishTimeout == 0 {
		c.EstablishTimeout = DefaultEstablishTimeout
	}
	if c.RecoveryTimeout <= 0 {
		c.RecoveryTimeout = DefaultRecoveryTimeout
	}
	if c.TradingRate <= 0 {
		c.TradingRate = DefaultTradingRate
	}
	if c.MaxRecoverMessages == 0 || c.MaxRecoverMessages > DefaultMaxRecoverMessages {
		c.MaxRecoverMessages = DefaultMaxRecoverMessages
	}
	if c.Handler == nil {
		c.Handler = func(Frame) {}
	}
	if c.Logger == nil {
		c.Logger = moexlog.Noop()
	}
	if c.Dialer == nil {
		c.Dialer = func(ctx context.Context, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: c.DialTimeout}
			return d.DialContext(ctx, "tcp", addr)
		}
	}
	return c
}

func (c Config) validate() error {
	if c.PreviousServerNext != 0 && (c.NextSeqNo == 0 || c.NextSeqNo > c.PreviousServerNext || c.PreviousServerNext == NullUint64) {
		return fmt.Errorf("%w: inconsistent resume cursors", ErrRecovery)
	}
	if len(c.Credentials) > CredentialsLen {
		return ErrCredentialsTooLong
	}
	ms := c.KeepaliveInterval / time.Millisecond
	if ms < time.Duration(MinKeepaliveMillis) || ms > time.Duration(MaxKeepaliveMillis) {
		return ErrKeepaliveOutOfRange
	}
	if c.TradingRate > maxTradingRate {
		return ErrTradingRateOutOfRange
	}
	return nil
}

// Progress holds the inclusive sequence numbers of the last complete frame,
// decoded reply and contiguous applied prefix. The starting prefix is the
// resume point minus one. Historical Replay never rewinds these counters.
type Progress struct {
	Received, Decoded, Applied uint64
}

// Session — one established TWIME session.
type Session struct {
	cfg   Config
	log   moexlog.Logger
	met   *metrics
	conn  net.Conn
	rd    *Reader
	pacer *Pacer

	writeMu           sessionLock
	writeDeadline     time.Time
	establishDeadline time.Time
	outcomeMu         sync.Mutex // fences journal admission and transport accounting against Done
	journalPending    int
	writeErr          error
	wbuf              []byte
	lastSent          atomic.Int64 // unix nanos
	lastRecv          atomic.Int64

	decoded Application // reader-owned scratch, supplied to callbacks by value

	initialNext     uint64 // неизменяемый курсор из EstablishmentAck
	serverKeepalive time.Duration
	nextSeq         atomic.Uint64 // server position, retained across failure

	recMu        sessionLock
	progress     Progress
	sendBlocked  atomic.Bool   // recovery or managed application, checked immediately before Write
	applyWait    chan struct{} // allocated only when a sender waits on live delivery
	recActive    bool
	pending      replayRange // still to deliver, independent of live progress
	recRequest   RetransmitRequest
	recRemaining uint32 // frames left in the current Retransmission block
	recTimer     *time.Timer
	recWriteCtx  context.Context // canceled only on recovery timeout
	recovered    chan struct{}

	terminateSent bool // under outcomeMu, distinguishes an early EOF from a clean shutdown
	terminating   atomic.Bool
	closing       chan struct{} // wakes senders before the Terminate acknowledgement
	done          chan struct{}
	closeOnce     sync.Once
	errMu         sync.Mutex
	err           error
}

var closedCh = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

// Dial connects, performs Establish and starts the session goroutines.
// On EstablishmentReject the error is *EstablishError; the caller must
// not reconnect sooner than MinReconnectInterval.
func Dial(ctx context.Context, cfg Config) (*Session, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	budget, managed := ctx.Value(loginBudgetKey{}).(*LoginBudget)
	if managed && (budget == nil || budget.pacer == nil || budget.login != cfg.Credentials || budget.pacer.Limit() != cfg.TradingRate) {
		return nil, ErrBudgetMismatch
	}
	conn, err := cfg.Dialer(ctx, cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("twime: dial %s: %w", cfg.Addr, err)
	}
	s := &Session{
		cfg:       cfg,
		writeMu:   make(sessionLock, 1),
		recMu:     make(sessionLock, 1),
		log:       cfg.Logger,
		met:       newMetrics(cfg.Metrics),
		conn:      conn,
		rd:        NewReader(conn),
		wbuf:      make([]byte, 0, 4096),
		recovered: closedCh,
		closing:   make(chan struct{}),
		done:      make(chan struct{}),
	}
	if managed {
		s.pacer = budget.pacer
	} else {
		s.pacer = NewPacer(cfg.TradingRate, nil)
	}
	now := time.Now().UnixNano()
	s.lastSent.Store(now)
	s.lastRecv.Store(now)
	if err := s.establish(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		// The timeout callback may already have cleared recActive. The
		// first request still pins the Ack for the next reconnect.
		if s.recTimer != nil {
			if !s.recTimer.Stop() {
				err = errRecoveryTimeout
			}
			return nil, &RecoveryStartError{ServerNext: s.initialNext, cause: err}
		}
		return nil, err
	}
	s.establishDeadline = time.Time{}
	s.writeDeadline = time.Time{}
	go s.readLoop()
	go s.keepaliveLoop()
	return s, nil
}

func (s *Session) establish(ctx context.Context) error {
	deadline := time.Now().Add(s.cfg.EstablishTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := s.conn.SetDeadline(deadline); err != nil {
		return err
	}
	s.establishDeadline = deadline
	s.writeDeadline = deadline

	req := Establish{
		Timestamp:         TimestampOf(time.Now()),
		KeepaliveInterval: uint32(s.cfg.KeepaliveInterval / time.Millisecond),
		Credentials:       s.cfg.Credentials,
	}
	if err := s.writeControl(ctx, req); err != nil {
		return err
	}
	for {
		f, err := s.rd.ReadFrame()
		if err != nil {
			return fmt.Errorf("twime: waiting for EstablishmentAck: %w", err)
		}
		s.lastRecv.Store(time.Now().UnixNano())
		if j := s.cfg.Journal; j != nil {
			j.received(s.done, f)
		}
		s.met.onReceived(f.Template())
		switch f.Template() {
		case TemplateEstablishmentAck:
			ack, err := f.EstablishmentAck()
			if err != nil {
				return err
			}
			if ack.RequestTimestamp != req.Timestamp {
				return &ProtocolError{Template: f.Template(), Phase: "establish timestamp"}
			}
			if ack.NextSeqNo == 0 || ack.NextSeqNo == NullUint64 {
				return fmt.Errorf("%w: invalid initial sequence", ErrRecovery)
			}
			start := ack.NextSeqNo
			if want := s.cfg.NextSeqNo; want != 0 && want < start {
				start = want
			}
			s.progress = Progress{Received: start - 1, Decoded: start - 1, Applied: start - 1}
			s.initialNext = ack.NextSeqNo
			s.serverKeepalive = time.Duration(ack.KeepaliveInterval) * time.Millisecond
			if s.serverKeepalive == 0 {
				s.serverKeepalive = time.Duration(MinKeepaliveMillis) * time.Millisecond
			}
			s.nextSeq.Store(ack.NextSeqNo)
			s.log.Info("twime: session established",
				moexlog.Str("addr", s.cfg.Addr),
				moexlog.Int("server_keepalive_ms", int64(ack.KeepaliveInterval)),
				moexlog.Int("next_seq_no", int64(ack.NextSeqNo)),
				moexlog.Int("expected_seq_no", int64(s.cfg.NextSeqNo)))
			if err := s.planRecovery(ack.NextSeqNo); err != nil {
				return &RecoveryStartError{ServerNext: ack.NextSeqNo, cause: err}
			}
			return nil
		case TemplateEstablishmentReject:
			rej, err := f.EstablishmentReject()
			if err != nil {
				return err
			}
			s.met.onEstablishReject(rej.Code)
			return &EstablishError{Code: rej.Code}
		case TemplateTerminate:
			t, err := f.Terminate()
			if err != nil {
				return err
			}
			s.met.onTerminate(t.Code)
			return &TerminateError{Code: t.Code}
		case TemplateSequence:
			// Tolerated: some gateways heartbeat before the ack lands.
			continue
		default:
			return &ProtocolError{Template: f.Template(), Phase: "establish"}
		}
	}
}

// planRecovery compares the gateway's NextSeqNo with the one carried over
// from the previous session and, if messages were missed, starts the
// first RetransmitRequest. Sends are held until recovery completes.
func (s *Session) planRecovery(serverNext uint64) error {
	want := s.cfg.NextSeqNo
	switch {
	case want > serverNext || s.cfg.PreviousServerNext > serverNext:
		s.met.seqMismatch.Inc()
		return fmt.Errorf("%w: server sequence reset to %d", ErrRecovery, serverNext)
	case want == 0 || want == serverNext:
		return nil
	}
	s.recMu.Lock()
	defer s.recMu.Unlock()
	err := s.startRecoveryLocked(replayRange{want, serverNext})
	if err != nil && !s.recActive {
		// The login gap was rejected before the first request.
		s.met.seqMismatch.Inc()
	}
	return err
}

// startRecoveryLocked — recMu held.
func (s *Session) startRecoveryLocked(r replayRange) error {
	if err := r.validate(s.nextSeq.Load(), s.cfg.MaxRecoverMessages); err != nil {
		return err
	}
	s.sendBlocked.Store(true)
	s.recActive = true
	s.pending = r
	s.recRemaining = 0
	s.recovered = make(chan struct{})
	s.log.Warn("twime: recovering missed application messages",
		moexlog.Int("from", int64(r.first)), moexlog.Int("to", int64(r.next)))
	return s.requestNextChunkLocked()
}

// requestNextChunkLocked — recMu held. Sends the next RetransmitRequest
// or finishes recovery when the gap is closed.
func (s *Session) requestNextChunkLocked() error {
	if s.pending.first == s.pending.next {
		s.finishRecoveryLocked()
		return nil
	}
	count := s.pending.next - s.pending.first
	if count > MaxRetransmitCount {
		count = MaxRetransmitCount
	}
	s.met.retransmitRq.Inc()
	s.recRequest = RetransmitRequest{
		Timestamp: TimestampOf(time.Now()),
		FromSeqNo: s.pending.first,
		Count:     uint32(count),
	}
	// Wake a request queued on writeMu before fail waits for recMu.
	// Closing the connection only interrupts an active socket write.
	if s.recTimer == nil {
		ctx, cancel := context.WithCancel(context.Background())
		s.recWriteCtx = ctx
		s.recTimer = time.AfterFunc(s.cfg.RecoveryTimeout, func() {
			cancel()
			s.fail(errRecoveryTimeout)
		})
	} else {
		s.recTimer.Reset(s.cfg.RecoveryTimeout)
	}
	if err := s.writeControl(s.recWriteCtx, s.recRequest); err != nil {
		// Dial can return directly on failure. Disarm the timer unless
		// its callback already interrupted the write.
		if !s.recTimer.Stop() {
			return errRecoveryTimeout
		}
		// ErrClosing only describes an unsent command, never orders
		// awaiting a recovered reply.
		if errors.Is(err, ErrClosing) {
			return ErrRecovery
		}
		return err
	}
	return nil
}

func (s *Session) finishRecoveryLocked() {
	if !s.recActive {
		return
	}
	s.recActive = false
	s.sendBlocked.Store(false)
	s.recRemaining = 0
	close(s.recovered)
	s.log.Info("twime: recovery complete", moexlog.Int("next_seq_no", int64(s.nextSeq.Load())))
}

func (s *Session) recoveredCh() <-chan struct{} {
	s.recMu.Lock()
	defer s.recMu.Unlock()
	return s.recovered
}

// Recovered — closed when no sequence recovery is pending. Dial returns
// before recovery completes. При разрыве канал тоже закрывается, проверяйте Err и Done.
func (s *Session) Recovered() <-chan struct{} { return s.recoveredCh() }

// Recovering — a retransmission is in progress.
func (s *Session) Recovering() bool {
	s.recMu.Lock()
	defer s.recMu.Unlock()
	return s.recActive
}

// Progress returns a consistent snapshot, including after Done.
func (s *Session) Progress() Progress {
	s.recMu.Lock()
	defer s.recMu.Unlock()
	return s.progress
}

// SequenceState samples application progress, server position and recovery
// together. The server position survives Done and may exceed Applied+1.
func (s *Session) SequenceState() (Progress, uint64, bool) {
	s.recMu.Lock()
	defer s.recMu.Unlock()
	return s.progress, s.nextSeq.Load(), s.recActive
}

// NextSeqNo retains the legacy live/retired contract. For an unambiguous
// resume point use Progress().Applied + 1, including during recovery.
func (s *Session) NextSeqNo() uint64 {
	select {
	case <-s.done:
		return s.Progress().Applied + 1
	default:
		return s.nextSeq.Load()
	}
}

// InitialNextSeqNo возвращает курсор именно из ответа на вход.
func (s *Session) InitialNextSeqNo() uint64 { return s.initialNext }

// ServerKeepalive — interval promised by the gateway in EstablishmentAck.
func (s *Session) ServerKeepalive() time.Duration { return s.serverKeepalive }

// Pacer — the session's trading-budget limiter (read-only use: InFlight,
// Penalty, Waits).
func (s *Session) Pacer() *Pacer { return s.pacer }

// Done — closed when the session is over (any reason).
func (s *Session) Done() <-chan struct{} { return s.done }

// Err — why the session ended; nil for a clean Terminate handshake, nil
// before the session ends.
func (s *Session) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

// send writes a heartbeat without pacing or a recovery barrier.
func (s *Session) send(m Marshaler) error {
	err := s.writeControl(context.Background(), m)
	if err != nil && err != ErrClosing {
		s.fail(err)
	}
	return err
}

func (s *Session) writeLockedContext(ctx context.Context, deadline time.Time, r *reservation, msgs ...Marshaler) (int, bool, error) {
	// A sender queued on writeMu must not journal or authorize a late order.
	if s.terminating.Load() && (r != nil || msgs[0].Template() != TemplateTerminate) {
		return 0, false, ErrClosing
	}
	select {
	case <-s.done:
		return 0, false, s.closedErr()
	default:
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if s.writeErr != nil {
		return 0, false, s.writeErr
	}
	if err := s.armWrite(ctx, deadline); err != nil {
		return 0, false, err
	}
	s.wbuf = s.wbuf[:0]
	for _, m := range msgs {
		s.wbuf = m.Append(s.wbuf)
	}
	// A queued Send can still wait here without replaying a journal entry
	// or consuming a one-shot grant. Wait only after releasing writeMu.
	j := s.cfg.Journal
	if r != nil && !s.pacer.managed && (j != nil || s.cfg.SendGuard != nil) {
		if err := s.pacer.confirm(r); err != nil {
			s.met.pacerWaits.Inc()
			return 0, false, err
		}
		r.canWait = false
	}
	if j != nil {
		if err := s.admitJournal(msgs); err != nil {
			return 0, false, err
		}
	}
	// Pacing waits and attempt registration precede the local grant. There
	// are no journal locks or calls to user encoders after the grant.
	err := s.authorize(ctx, r)
	// A penalty may also arrive during journal admission or the grant.
	// Once either has run, refuse the batch without an automatic retry.
	if err == nil && r != nil {
		err = s.pacer.confirm(r)
		if err != nil {
			s.met.pacerWaits.Inc()
		} else {
			err = ctx.Err()
		}
	}
	// Shutdown may have interrupted authorization. Only an actual socket
	// write (unblocked by Close) may delay publication of its outcome.
	s.outcomeMu.Lock()
	select {
	case <-s.done:
		s.outcomeMu.Unlock()
		return 0, false, s.interruptedSendErr()
	default:
	}
	s.journalPending = 0
	if err == nil && r != nil {
		err = s.applicationErr()
	}
	if err != nil {
		if j != nil {
			j.aborted(len(msgs))
		}
		s.outcomeMu.Unlock()
		return 0, false, err
	}
	n, err := s.conn.Write(s.wbuf)
	if err != nil {
		err = s.writeError(ctx, err)
	} else if n != len(s.wbuf) {
		err = io.ErrShortWrite
	}
	if err == nil && r == nil && msgs[0].Template() == TemplateTerminate {
		s.terminateSent = true
	}
	if j != nil {
		j.transmitted(s.wbuf, len(msgs), n, err)
	}
	s.outcomeMu.Unlock()
	if err != nil {
		s.writeErr = err
		return n, true, err
	}
	s.lastSent.Store(time.Now().UnixNano())
	for _, m := range msgs {
		s.met.onSent(m.Template())
	}
	return n, true, nil
}

func (s *Session) authorize(ctx context.Context, r *reservation) error {
	// For a managed budget, verify the encoded classes as well as the declared
	// templates. A mismatched encoder cannot spend a cancel slot on a new order.
	checkBatch := r != nil && s.pacer.managed
	if guard := s.cfg.SendGuard; guard != nil || checkBatch {
		var encoded tradingBatch
		for b := s.wbuf; len(b) > 0; {
			h, err := sbe.DecodeHeader(b)
			end := sbe.HeaderSize + int(h.BlockLength)
			if err != nil || end > len(b) {
				return ErrSendRevoked
			}
			if checkBatch {
				encoded.count(h.TemplateID)
			}
			if guard != nil && IsTradingTemplate(h.TemplateID) {
				if err := ctx.Err(); err != nil {
					return err
				}
				// Every trading request in messages.go starts with ClOrdID.
				if h.BlockLength < 8 || !guard(ctx, h.TemplateID, sbe.U64(b, sbe.HeaderSize)) {
					return ErrSendRevoked
				}
			}
			b = b[end:]
		}
		if checkBatch && encoded != r.batch {
			return ErrSendRevoked
		}
	}
	return ctx.Err()
}

func (b *tradingBatch) count(id uint16) {
	if isCancelTemplate(id) {
		b.cancels++
	} else if IsTradingTemplate(id) {
		b.regular++
	}
}

func tradingCount(msgs []Marshaler) tradingBatch {
	var batch tradingBatch
	for _, m := range msgs {
		batch.count(m.Template())
	}
	return batch
}

// A caller awakened by a matched reply may submit the next request while
// its handler is still returning. Wait for that decision without allocating
// a channel for each delivery. Recovery already has its own barrier.
func (s *Session) sendReady(ctx context.Context) (<-chan struct{}, error) {
	if !s.sendBlocked.Load() {
		return closedCh, nil
	}
	if err := s.recMu.lockUntil(ctx, writeLimit(ctx), s.closing); err != nil {
		return nil, err
	}
	defer s.recMu.Unlock()
	if !s.recActive && s.sendBlocked.Load() {
		if s.applyWait == nil {
			s.applyWait = make(chan struct{})
		}
		return s.applyWait, nil
	}
	return s.recovered, nil
}

// Send writes msgs as one TCP write (pipelining: N frames, one syscall,
// still N transactions for the budget). It blocks while sequence
// recovery is pending and while the pacer or a FloodReject penalty
// requires. A bound LoginBudget returns *BudgetError without a pacing
// wait. Either budget returns *BudgetError if a reused slot prevents
// confirmation or the batch is refused after journal admission or a
// one-shot grant. A batch exceeding either quota fails with ErrBatchTooLarge.
// Terminate interrupts pending sends with ErrClosing, including cancels.
// Если разрыв обнаружен за время ожидания лимита, вернётся ErrRecovering без отправки.
func (s *Session) Send(ctx context.Context, msgs ...Marshaler) error {
	_, err := s.SendTracked(ctx, msgs...)
	return err
}

// SendTracked is Send with the byte count for this call only. A positive
// count with an error leaves the application outcome unknown. A previous
// session failure must never be attributed to a subsequent request.
func (s *Session) SendTracked(ctx context.Context, msgs ...Marshaler) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, nil
	}
	select {
	case <-s.done:
		return 0, s.closedErr()
	default:
	}
	ready, err := s.sendReady(ctx)
	if err != nil {
		return 0, err
	}
	select {
	case <-ready:
	case <-s.closing:
		return 0, ErrClosing
	case <-s.done:
		return 0, s.interruptedSendErr()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if s.terminating.Load() {
		return 0, ErrClosing
	}
	select {
	case <-s.done:
		return 0, s.interruptedSendErr()
	default:
	}
	batch := tradingCount(msgs)
	for {
		r, err := s.pacer.reserve(batch, !s.pacer.managed)
		if err != nil {
			return 0, err
		}
		if r.wait == 0 {
			n, err := s.writeApplication(ctx, &r, msgs...)
			if r.wait == 0 || !r.canWait {
				return n, err
			}
		} else {
			s.met.pacerWaits.Inc()
			if !r.canWait {
				return 0, &BudgetError{Wait: r.wait}
			}
		}
		t := time.NewTimer(r.wait)
		select {
		case <-t.C:
		case <-r.refunded:
			t.Stop()
		case <-s.closing:
			t.Stop()
			return 0, ErrClosing
		case <-s.done:
			t.Stop()
			return 0, s.interruptedSendErr()
		case <-ctx.Done():
			t.Stop()
			return 0, ctx.Err()
		}
	}
}

// TrySend is Send without waiting: *BudgetError when the pacer would
// block, ErrRecovering during recovery, ErrClosing during Terminate,
// ErrClosed after the end.
func (s *Session) TrySend(msgs ...Marshaler) error {
	if len(msgs) == 0 {
		return nil
	}
	select {
	case <-s.done:
		return s.closedErr()
	default:
	}
	if s.terminating.Load() {
		return ErrClosing
	}
	if s.sendBlocked.Load() {
		return ErrRecovering
	}
	r, err := s.pacer.reserve(tradingCount(msgs), false)
	if err != nil {
		return err
	}
	if r.wait > 0 {
		s.met.pacerWaits.Inc()
		return &BudgetError{Wait: r.wait}
	}
	_, err = s.writeApplication(context.Background(), &r, msgs...)
	return err
}

func (s *Session) applicationErr() error {
	if s.terminating.Load() {
		return ErrClosing
	}
	if s.sendBlocked.Load() {
		return ErrRecovering
	}
	return nil
}

// Keep recMu -> writeMu order and share a single limit across both waits
// and the socket. Only an attempted Write consumes the reservation.
func (s *Session) writeApplication(ctx context.Context, r *reservation, msgs ...Marshaler) (int, error) {
	deadline := writeLimit(ctx)
	if err := s.recMu.lockUntil(ctx, deadline, s.closing); err != nil {
		s.pacer.refund(r.ticket)
		return 0, err
	}
	err := s.applicationErr()
	if err == nil {
		err = s.writeMu.lockUntil(ctx, deadline, s.closing)
	}
	s.recMu.Unlock()
	if err != nil {
		s.pacer.refund(r.ticket)
		return 0, err
	}
	alreadyFailed := s.writeErr != nil
	n, attempted, err := s.writeLockedContext(ctx, deadline, r, msgs...)
	transportFailure := !alreadyFailed && s.writeErr != nil
	s.writeMu.Unlock()
	if err != nil {
		if !attempted {
			s.pacer.refund(r.ticket)
			// Either confirm can set a delay while Terminate starts.
			// Shutdown takes precedence over both retry and BudgetError.
			if r.wait > 0 && s.terminating.Load() {
				r.canWait = false
				return 0, ErrClosing
			}
		}
		if transportFailure {
			s.fail(err)
		}
	}
	return n, err
}

// A fast acknowledgement may have closed both channels before the
// waiting sender runs. Keep its refusal distinct from a new call on Done.
func (s *Session) interruptedSendErr() error {
	if s.terminating.Load() {
		return ErrClosing
	}
	return s.closedErr()
}

func (s *Session) closedErr() error {
	if err := s.Err(); err != nil {
		return err
	}
	return ErrClosed
}

// Terminate performs the graceful handshake: sends Terminate(Finished),
// keeps reading until the gateway's Terminate arrives (in-flight
// execution reports are still delivered to Handler), then closes. If
// ctx expires first the socket is closed anyway. Returns nil on a clean
// handshake.
func (s *Session) Terminate(ctx context.Context) error {
	// Serialize the start of the handshake with fail publishing Done.
	// Do not take writeMu here: a pending send must see the shutdown
	// even while it holds writeMu during authorization.
	s.errMu.Lock()
	select {
	case <-s.done:
		err := s.err
		s.errMu.Unlock()
		return err
	default:
	}
	start := !s.terminating.Load()
	if start {
		s.terminating.Store(true)
		close(s.closing)
	}
	s.errMu.Unlock()
	if start {
		// Cancellation without a deadline must also interrupt the frame.
		stop := context.AfterFunc(ctx, func() { s.fail(ctx.Err()) })
		err := s.writeControl(ctx, Terminate{Code: TerminationFinished})
		stop()
		if err != nil {
			s.fail(err)
			return s.Err()
		}
	}
	select {
	case <-s.done:
		return s.Err()
	case <-ctx.Done():
		s.fail(ctx.Err())
		return ctx.Err()
	}
}

// Close drops the connection immediately without the Terminate
// handshake. Orders under Cancel-on-Disconnect are cancelled by the
// gateway.
func (s *Session) Close() error {
	s.fail(ErrClosed)
	return nil
}

// fail ends the session once; the first error wins, nil means a clean
// termination.
func (s *Session) fail(err error) {
	s.closeOnce.Do(func() {
		_ = s.conn.Close()
		s.recMu.Lock()
		if err == nil && s.sendBlocked.Load() {
			err = ErrRecovery
		}
		// Never queue behind a sender preparing a frame under writeMu.
		// Close interrupts an active Write. Account for it or abort the
		// prepared attempt before publishing Done.
		s.outcomeMu.Lock()
		if err == nil && !s.terminateSent {
			err = ErrClosed
		}
		if s.journalPending != 0 {
			s.cfg.Journal.aborted(s.journalPending)
			s.journalPending = 0
		}
		s.errMu.Lock()
		s.err = err
		close(s.done)
		s.errMu.Unlock()
		s.outcomeMu.Unlock()
		if s.recActive {
			if s.recTimer != nil {
				s.recTimer.Stop()
			}
			s.recActive = false
			close(s.recovered)
		}
		s.recMu.Unlock()
	})
}

func (s *Session) readLoop() {
	for {
		f, err := s.rd.ReadFrame()
		if err != nil {
			if s.terminating.Load() && (err == io.EOF || errors.Is(err, net.ErrClosed)) {
				// Gateway closed after our Terminate without answering:
				// treat as a clean end.
				s.fail(nil)
				return
			}
			select {
			case <-s.done:
			default:
				if err == io.EOF {
					err = fmt.Errorf("twime: gateway closed the connection: %w", ErrClosed)
				}
				s.log.Warn("twime: read failed", moexlog.Err(err))
			}
			s.fail(err)
			return
		}
		s.lastRecv.Store(time.Now().UnixNano())
		if j := s.cfg.Journal; j != nil {
			j.received(s.done, f)
		}
		s.met.onReceived(f.Template())
		if !s.dispatch(f) {
			return
		}
	}
}

// dispatch handles one frame; false = the session is over.
func (s *Session) dispatch(f Frame) bool {
	switch f.Template() {
	case TemplateSequence:
		seq, err := f.Sequence()
		if err != nil {
			s.fail(err)
			return false
		}
		if err := s.onServerSequence(seq.NextSeqNo); err != nil {
			s.fail(err)
			return false
		}
	case TemplateTerminate:
		t, err := f.Terminate()
		if err != nil {
			s.fail(err)
			return false
		}
		if s.terminating.Load() {
			s.log.Info("twime: terminate acknowledged", moexlog.Str("code", t.Code.String()))
			s.fail(nil)
			return false
		}
		s.met.onTerminate(t.Code)
		s.log.Warn("twime: terminated by gateway", moexlog.Str("code", t.Code.String()),
			moexlog.Str("code_num", codeLabel(uint8(t.Code))))
		s.fail(&TerminateError{Code: t.Code})
		return false
	case TemplateRetransmission:
		r, err := f.Retransmission()
		if err != nil {
			s.fail(err)
			return false
		}
		if err := s.onRetransmission(r); err != nil {
			s.fail(err)
			return false
		}
	case TemplateFloodReject:
		fr, err := f.FloodReject()
		if err != nil {
			s.fail(err)
			return false
		}
		s.met.floodRejects.Inc()
		s.pacer.Penalize(fr.Penalty())
		s.log.Warn("twime: flood reject", moexlog.Int("clordid", int64(fr.ClOrdID)),
			moexlog.Int("queue_size", int64(fr.QueueSize)), moexlog.Int("penalty_us", int64(fr.PenaltyRemain)))
		s.cfg.Handler(f)
	case TemplateSessionReject:
		sr, err := f.SessionReject()
		if err != nil {
			s.fail(err)
			return false
		}
		s.met.onSessionReject(sr.Reason)
		s.cfg.Handler(f)
	case TemplateBusinessMessageReject:
		if _, err := f.BusinessMessageReject(); err != nil {
			s.fail(err)
			return false
		}
		s.met.businessRej.Inc()
		s.cfg.Handler(f)
	case TemplateEstablishmentAck, TemplateEstablishmentReject:
		s.log.Warn("twime: unexpected establish frame after handshake", moexlog.Int("template", int64(f.Template())))
	default:
		if IsSessionTemplate(f.Template()) {
			s.log.Warn("twime: unknown session-layer frame", moexlog.Int("template", int64(f.Template())))
			return true
		}
		if err := s.deliver(f); err != nil {
			s.fail(err)
			return false
		}
	}
	return true
}

// Number, decode and acknowledge in reader order. Do not hold recMu across
// application code: shutdown must be able to fence a late acknowledgement.
func (s *Session) deliver(f Frame) error {
	s.recMu.Lock()
	err := s.receiveLocked(&f)
	s.recMu.Unlock()
	if err != nil {
		return err
	}
	if s.cfg.Apply != nil {
		if err := s.cfg.Apply(s.decoded); err != nil {
			return fmt.Errorf("%w: applying sequence %d: %w", ErrRecovery, f.SeqNo, err)
		}
	} else if s.cfg.OnApplication != nil {
		s.cfg.OnApplication(s.decoded)
	} else {
		s.cfg.Handler(f)
	}

	s.recMu.Lock()
	defer s.recMu.Unlock()
	select {
	case <-s.done:
		return ErrClosed
	default:
	}
	// If Stop loses to the timeout callback, fail owns shutdown. Never
	// acknowledge a late reply or unblock senders in that case.
	if f.Retransmitted && !s.recTimer.Stop() {
		return errRecoveryTimeout
	}
	if f.SeqNo == s.progress.Applied+1 {
		s.progress.Applied = f.SeqNo
	}
	if !f.Retransmitted && s.cfg.Apply != nil {
		s.sendBlocked.Store(false)
		if s.applyWait != nil {
			close(s.applyWait)
			s.applyWait = nil
		}
	}
	if !f.Retransmitted {
		return nil
	}
	s.pending.first++
	s.recRemaining--
	s.met.retransmitted.Inc()
	if s.recRemaining == 0 {
		return s.requestNextChunkLocked()
	}
	s.recTimer.Reset(s.cfg.RecoveryTimeout)
	return nil
}

func (s *Session) receiveLocked(f *Frame) error {
	select {
	case <-s.done:
		return ErrClosed
	default:
	}
	if s.recActive {
		if s.recRemaining == 0 {
			return fmt.Errorf("%w: application before retransmission header", ErrRecovery)
		}
		f.SeqNo, f.Retransmitted = s.pending.first, true
	} else {
		if s.cfg.historyOnly {
			return fmt.Errorf("%w: live frame on history reader", ErrRecovery)
		}
		if s.cfg.Apply != nil {
			s.sendBlocked.Store(true)
		}
		f.SeqNo = s.nextSeq.Load()
	}
	s.progress.Received = max(s.progress.Received, f.SeqNo)
	if err := f.decodeApplication(&s.decoded); err != nil {
		s.sendBlocked.Store(true)
		return fmt.Errorf("%w: decoding sequence %d: %w", ErrRecovery, f.SeqNo, err)
	}
	s.progress.Decoded = max(s.progress.Decoded, f.SeqNo)
	if f.SeqNo >= NullUint64-1 || f.SeqNo > s.progress.Applied+1 {
		s.sendBlocked.Store(true)
		return fmt.Errorf("%w: invalid application sequence %d", ErrRecovery, f.SeqNo)
	}
	if !f.Retransmitted {
		s.nextSeq.Store(f.SeqNo + 1)
	}
	return nil
}

func (s *Session) onRetransmission(r Retransmission) error {
	s.recMu.Lock()
	defer s.recMu.Unlock()
	q := s.recRequest
	if !s.recActive || s.recTimer == nil || s.recRemaining != 0 || r.NextSeqNo != q.FromSeqNo || r.RequestTimestamp != q.Timestamp || r.Count != q.Count {
		s.met.seqMismatch.Inc()
		return fmt.Errorf("%w: unexpected retransmission header", ErrRecovery)
	}
	if !s.recTimer.Stop() {
		return errRecoveryTimeout
	}
	s.recTimer.Reset(s.cfg.RecoveryTimeout)
	s.recRemaining = r.Count
	return nil
}

// onServerSequence checks the gateway's heartbeat counter against ours.
// Over TCP a mismatch means messages were lost between sessions that
// Dial did not recover, or a bug; the gateway is authoritative.
func (s *Session) onServerSequence(serverNext uint64) error {
	cur := s.nextSeq.Load()
	if serverNext == cur {
		return nil
	}
	s.met.seqMismatch.Inc()
	s.recMu.Lock()
	defer s.recMu.Unlock()
	select {
	case <-s.done:
		return ErrClosed
	default:
	}
	s.sendBlocked.Store(true)
	if serverNext == NullUint64 || serverNext < cur {
		return fmt.Errorf("%w: inconsistent server sequence", ErrRecovery)
	}
	// Retain the high-water mark for reconnect without extending the
	// pending interval or acknowledging any part of the new gap.
	s.nextSeq.Store(serverNext)
	if s.recActive || s.cfg.historyOnly {
		return fmt.Errorf("%w: server sequence changed during recovery", ErrRecovery)
	}
	return s.startRecoveryLocked(replayRange{cur, serverNext})
}

// keepaliveLoop sends a client heartbeat when nothing else has been sent
// for half the promised interval, and declares the gateway dead after
// two of its own intervals of silence.
func (s *Session) keepaliveLoop() {
	period := s.cfg.KeepaliveInterval / 2
	if period < MinHeartbeatSpacing {
		period = MinHeartbeatSpacing
	}
	tick := time.NewTicker(period)
	defer tick.Stop()

	// Recheck the last receive time here so incoming frames need no timer updates.
	silence := 2 * s.serverKeepalive
	remaining := func() time.Duration {
		return silence - time.Since(time.Unix(0, s.lastRecv.Load()))
	}
	timeout := time.NewTimer(remaining())
	defer timeout.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-timeout.C:
			if left := remaining(); left > 0 {
				timeout.Reset(left)
				continue
			}
			s.log.Warn("twime: gateway silent", moexlog.Int("silence_ms", int64(silence/time.Millisecond)))
			s.fail(ErrServerSilent)
			return
		case now := <-tick.C:
			// Both timers may be ready. Leave expiry to the timeout case
			// before entering a potentially blocking heartbeat write.
			if !s.terminating.Load() && now.Sub(time.Unix(0, s.lastSent.Load())) >= period && remaining() > 0 {
				if err := s.send(Sequence{NextSeqNo: NullUint64}); err != nil {
					if err == ErrClosing {
						continue
					}
					return
				}
				s.met.heartbeats.Inc()
			}
		}
	}
}
