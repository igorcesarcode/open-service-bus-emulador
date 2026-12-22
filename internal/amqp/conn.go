package amqp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
)

const (
	connBufSize    = 64 * 1024
	connQueueDepth = 128
	connMaxDrain   = 64
)

// conn is one AMQP connection. All protocol state and socket writes are owned
// by the frame loop goroutine (serve/run); other goroutines interact with it
// through post.
type conn struct {
	server *Server
	nc     net.Conn
	log    *slog.Logger
	br     *bufio.Reader
	bw     *bufio.Writer

	ctx    context.Context
	cancel context.CancelFunc

	// Negotiated during open.
	remoteOpen  *frames.Open
	maxFrameIn  uint32
	maxFrameOut uint32
	remoteIdle  time.Duration
	channelMax  uint16

	sessionsIn  map[uint16]*Session
	sessionsOut map[uint16]*Session

	reqMu     sync.Mutex
	reqQ      []func()
	reqHead   int
	reqClosed bool
	reqWake   chan struct{}

	done     chan struct{}
	closed   atomic.Bool
	stopOnce sync.Once
	stopErr  *frames.Error
	stopMu   sync.Mutex
	stopCh   chan struct{}

	// Owned exclusively by serve/run goroutine.
	writeScratch []byte
	lastWrite    time.Time
}

func newConn(s *Server, nc net.Conn) *conn {
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), connDataKey{}, &sync.Map{}))
	return &conn{
		server:       s,
		nc:           nc,
		log:          s.logger().With("remote", nc.RemoteAddr().String()),
		br:           bufio.NewReaderSize(nc, connBufSize),
		bw:           bufio.NewWriterSize(nc, connBufSize),
		ctx:          ctx,
		cancel:       cancel,
		sessionsIn:   make(map[uint16]*Session),
		sessionsOut:  make(map[uint16]*Session),
		reqWake:      make(chan struct{}, 1),
		done:         make(chan struct{}),
		stopCh:       make(chan struct{}),
		writeScratch: make([]byte, 0, 256),
	}
}

// shutdown asks the frame loop to close the connection with err.
func (c *conn) shutdown(err *frames.Error) {
	c.stopOnce.Do(func() {
		c.stopMu.Lock()
		c.stopErr = err
		c.stopMu.Unlock()
		close(c.stopCh)
	})
}

// enqueueReq appends fn to the FIFO frame-loop request queue without blocking
// or spawning goroutines. It reports false once the connection has closed.
func (c *conn) enqueueReq(fn func()) bool {
	if c.closed.Load() {
		return false
	}
	c.reqMu.Lock()
	if c.reqClosed {
		c.reqMu.Unlock()
		return false
	}
	wasEmpty := c.reqHead == len(c.reqQ)
	c.reqQ = append(c.reqQ, fn)
	c.reqMu.Unlock()
	if wasEmpty {
		select {
		case c.reqWake <- struct{}{}:
		default:
		}
	}
	return true
}

// post schedules fn to run on the frame loop in FIFO order. It reports false
// if the connection has already finished.
func (c *conn) post(fn func()) bool {
	return c.enqueueReq(fn)
}

// postNonBlocking schedules fn to run on the frame loop in strict FIFO order
// without blocking or spawning goroutines (safe to invoke from the frame loop
// itself).
func (c *conn) postNonBlocking(fn func()) {
	c.enqueueReq(fn)
}

// drainReqs runs up to connMaxDrain queued callbacks on the frame loop.
func (c *conn) drainReqs(batch *[]func()) {
	c.reqMu.Lock()
	avail := len(c.reqQ) - c.reqHead
	if avail == 0 {
		c.reqMu.Unlock()
		return
	}
	n := min(avail, connMaxDrain)
	out := (*batch)[:0]
	out = append(out, c.reqQ[c.reqHead:c.reqHead+n]...)
	clear(c.reqQ[c.reqHead : c.reqHead+n])
	c.reqHead += n
	more := c.reqHead < len(c.reqQ)
	if !more {
		c.reqHead = 0
		if cap(c.reqQ) > 256 {
			c.reqQ = nil
		} else {
			c.reqQ = c.reqQ[:0]
		}
	}
	c.reqMu.Unlock()
	if more {
		select {
		case c.reqWake <- struct{}{}:
		default:
		}
	}
	for i, fn := range out {
		fn()
		out[i] = nil
	}
	*batch = out[:0]
}

func (c *conn) closeReqs() {
	c.reqMu.Lock()
	c.reqClosed = true
	clear(c.reqQ[c.reqHead:])
	c.reqQ = nil
	c.reqHead = 0
	c.reqMu.Unlock()
}

func (c *conn) serve() {
	defer c.nc.Close()
	defer c.cancel()
	defer func() {
		c.closed.Store(true)
		c.closeReqs()
		close(c.done)
	}()

	// A peer that connects but never completes the handshake must not hold
	// up shutdown, so unblock its reads when shutdown is requested.
	handshakeDone := make(chan struct{})
	stopperDone := make(chan struct{})
	go func() {
		defer close(stopperDone)
		select {
		case <-c.stopCh:
			c.nc.SetDeadline(time.Now())
		case <-handshakeDone:
		}
	}()
	err := c.handshake()
	close(handshakeDone)
	<-stopperDone
	if err != nil {
		if !errors.Is(err, io.EOF) {
			c.log.Debug("amqp handshake failed", "err", err)
		}
		return
	}
	c.log.Debug("amqp connection open", "container", c.remoteOpen.ContainerID, "hostname", c.remoteOpen.Hostname)
	if c.server.OnConnect != nil {
		c.server.OnConnect(c.ctx)
	}
	if c.server.OnDisconnect != nil {
		defer c.server.OnDisconnect(c.ctx)
	}

	incoming := make(chan frames.Frame, connQueueDepth)
	readErr := make(chan error, 1)
	go c.readLoop(incoming, readErr)

	err = c.run(incoming, readErr)
	c.teardown()
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		c.log.Debug("amqp connection closed", "err", err)
	} else {
		c.log.Debug("amqp connection closed by the peer", "container", c.remoteOpen.ContainerID)
	}
}

// handshake performs protocol header exchange, optional SASL and open.
func (c *conn) handshake() error {
	c.nc.SetDeadline(time.Now().Add(handshakeTimeout))
	defer c.nc.SetDeadline(time.Time{})
	select {
	case <-c.stopCh:
		c.nc.SetDeadline(time.Now())
		return ErrServerClosed
	default:
	}

	hdr, err := c.readProtocolHeader()
	if err != nil {
		return err
	}
	if hdr == frames.ProtocolHeaderSASL {
		if err := c.negotiateSASL(); err != nil {
			return err
		}
		if hdr, err = c.readProtocolHeader(); err != nil {
			return err
		}
	}
	if hdr != frames.ProtocolHeaderAMQP {
		// Reply with the header we support, then close, as the spec requires.
		_ = c.writeRaw(frames.ProtocolHeaderAMQP[:])
		_ = c.flush()
		return fmt.Errorf("unsupported protocol header % x", hdr)
	}
	if err := c.writeRaw(frames.ProtocolHeaderAMQP[:]); err != nil {
		return err
	}
	if err := c.flush(); err != nil {
		return err
	}

	f, err := frames.ReadFrame(c.br, c.server.maxFrameSize())
	if err != nil {
		return err
	}
	open, ok := f.Body.(*frames.Open)
	if !ok || f.Type != frames.TypeAMQP {
		return fmt.Errorf("first frame is %T, want open", f.Body)
	}
	c.remoteOpen = open
	if data := ConnData(c.ctx); data != nil {
		data.Store(hostnameKey{}, open.Hostname)
	}
	c.maxFrameIn = c.server.maxFrameSize()
	c.maxFrameOut = 1<<32 - 1
	if open.MaxFrameSize != nil {
		c.maxFrameOut = max(*open.MaxFrameSize, frames.MinMaxFrameSize)
	}
	c.channelMax = 1<<16 - 1
	if open.ChannelMax != nil {
		c.channelMax = *open.ChannelMax
	}
	c.remoteIdle = open.IdleTimeout

	maxFrame := c.maxFrameIn
	channelMax := c.channelMax
	if err := c.writeFrame(frames.TypeAMQP, 0, &frames.Open{
		ContainerID:  c.server.containerID(),
		MaxFrameSize: &maxFrame,
		ChannelMax:   &channelMax,
		IdleTimeout:  c.server.IdleTimeout,
	}, nil); err != nil {
		return err
	}
	return c.flush()
}

func (s *Server) containerID() string {
	if s.ContainerID == "" {
		return "open-service-bus"
	}
	return s.ContainerID
}

func (c *conn) readProtocolHeader() ([8]byte, error) {
	var hdr [8]byte
	_, err := io.ReadFull(c.br, hdr[:])
	return hdr, err
}

// negotiateSASL accepts the ANONYMOUS, PLAIN and MSSBCBS mechanisms.
// Credentials for PLAIN are validated via Server.AuthenticatePlain when set;
// otherwise CBS handles authorization on Service Bus connections.
func (c *conn) negotiateSASL() error {
	if err := c.writeRaw(frames.ProtocolHeaderSASL[:]); err != nil {
		return err
	}
	mechs := &frames.SASLMechanisms{Mechanisms: []encoding.Symbol{"ANONYMOUS", "PLAIN", "MSSBCBS"}}
	if err := c.writeFrame(frames.TypeSASL, 0, mechs, nil); err != nil {
		return err
	}
	if err := c.flush(); err != nil {
		return err
	}
	f, err := frames.ReadFrame(c.br, frames.MinMaxFrameSize*8)
	if err != nil {
		return err
	}
	init, ok := f.Body.(*frames.SASLInit)
	if !ok {
		return fmt.Errorf("expected sasl-init, got %T", f.Body)
	}
	code := frames.SASLCodeOK
	var authErr error
	switch init.Mechanism {
	case "ANONYMOUS", "MSSBCBS":
	case "PLAIN":
		// The initial response is "authzid\x00authcid\x00password".
		parts := splitNUL(init.InitialResponse)
		if len(parts) != 3 {
			code = frames.SASLCodeAuth
			authErr = fmt.Errorf("malformed SASL PLAIN initial response")
		} else {
			authzid, authcid, passwd := string(parts[0]), string(parts[1]), string(parts[2])
			if c.server.AuthenticatePlain != nil {
				identity, err := c.server.AuthenticatePlain(c.ctx, authzid, authcid, passwd)
				if err != nil {
					code = frames.SASLCodeAuth
					authErr = err
				} else if identity != nil {
					if data := ConnData(c.ctx); data != nil {
						data.Store(saslIdentityKey{}, identity)
					}
				}
			} else if authcid != "" {
				if data := ConnData(c.ctx); data != nil {
					data.Store(saslIdentityKey{}, authcid)
				}
			}
		}
	default:
		code = frames.SASLCodeAuth
		authErr = fmt.Errorf("unsupported SASL mechanism %q", init.Mechanism)
	}
	if err := c.writeFrame(frames.TypeSASL, 0, &frames.SASLOutcome{Code: code}, nil); err != nil {
		return err
	}
	if err := c.flush(); err != nil {
		return err
	}
	if code != frames.SASLCodeOK {
		if authErr != nil {
			return authErr
		}
		return fmt.Errorf("SASL authentication failed for mechanism %q", init.Mechanism)
	}
	return nil
}

func splitNUL(b []byte) [][]byte {
	var parts [][]byte
	start := 0
	for i, x := range b {
		if x == 0 {
			parts = append(parts, b[start:i])
			start = i + 1
		}
	}
	return append(parts, b[start:])
}

func (c *conn) readLoop(out chan<- frames.Frame, errc chan<- error) {
	var (
		scratch      []byte
		idle         = c.server.IdleTimeout
		refresh      time.Duration
		lastDeadline time.Time
	)
	if idle > 0 {
		refresh = max(idle/4, time.Millisecond)
	}
	for {
		if idle > 0 {
			now := time.Now()
			if lastDeadline.IsZero() || now.Sub(lastDeadline) >= refresh {
				c.nc.SetReadDeadline(now.Add(2 * idle))
				lastDeadline = now
			}
		}
		f, err := frames.ReadFrameReuse(c.br, c.maxFrameIn, &scratch)
		if err != nil {
			errc <- err
			return
		}
		if f.Body == nil {
			continue // heartbeat
		}
		select {
		case out <- f:
		case <-c.done:
			f.Release()
			return
		}
	}
}

// run is the frame loop. It returns when the connection must close.
func (c *conn) run(incoming <-chan frames.Frame, readErr <-chan error) error {
	var (
		hbCh       <-chan time.Time
		hbInterval time.Duration
	)
	if c.remoteIdle > 0 {
		hbInterval = max(c.remoteIdle/2, time.Millisecond)
		t := time.NewTicker(hbInterval)
		defer t.Stop()
		hbCh = t.C
		c.lastWrite = time.Now()
	}

	var reqBatch []func()
	for {
		select {
		case f := <-incoming:
			if err := c.handleFrame(f); err != nil {
				return c.finishRunError(err)
			}
		case <-c.reqWake:
			c.drainReqs(&reqBatch)
		case <-hbCh:
			if time.Since(c.lastWrite) >= hbInterval {
				if err := c.writeFrame(frames.TypeAMQP, 0, nil, nil); err != nil {
					return err
				}
			}
		case err := <-readErr:
			if errors.Is(err, frames.ErrFrameTooLarge) {
				c.closeWithError(NewError(CondFramingError, err.Error()))
				return err
			}
			// Drain all frames readLoop already buffered before EOF/error so
			// trailing messages, dispositions, or Close frames are never dropped.
			for {
				select {
				case f := <-incoming:
					if herr := c.handleFrame(f); herr != nil {
						return c.finishRunError(herr)
					}
				default:
					_ = c.flush()
					return err
				}
			}
		case <-c.stopCh:
			return c.handleStop()
		}

		// Coalesce immediately available incoming frames and posted work
		// before issuing a single buffered flush syscall.
		for range connMaxDrain {
			select {
			case f := <-incoming:
				if err := c.handleFrame(f); err != nil {
					return c.finishRunError(err)
				}
				continue
			case <-c.reqWake:
				c.drainReqs(&reqBatch)
				continue
			case <-c.stopCh:
				return c.handleStop()
			default:
			}
			break
		}
		if err := c.flush(); err != nil {
			return err
		}
	}
}

func (c *conn) handleStop() error {
	c.stopMu.Lock()
	e := c.stopErr
	c.stopMu.Unlock()
	c.closeWithError(e)
	return nil
}

func (c *conn) finishRunError(err error) error {
	var closeReq *closeRequested
	if errors.As(err, &closeReq) {
		_ = c.flush()
		return nil
	}
	c.closeWithError(asConnError(err))
	return err
}

// closeRequested signals that the peer closed the connection cleanly.
type closeRequested struct{}

func (*closeRequested) Error() string { return "peer closed connection" }

// connError is an error that closes the whole connection.
type connError struct{ err *frames.Error }

func (e *connError) Error() string { return e.err.Error() }

func asConnError(err error) *frames.Error {
	var ce *connError
	if errors.As(err, &ce) {
		return ce.err
	}
	var fe *frames.Error
	if errors.As(err, &fe) {
		return fe
	}
	return NewError(CondInternalError, err.Error())
}

func (c *conn) closeWithError(e *frames.Error) {
	if err := c.writeFrame(frames.TypeAMQP, 0, &frames.Close{Error: e}, nil); err != nil {
		c.log.Debug("writing close", "err", err)
		return
	}
	if err := c.flush(); err != nil {
		c.log.Debug("flushing close", "err", err)
	}
}

// teardown releases every session and link after the frame loop exits.
func (c *conn) teardown() {
	for _, s := range c.sessionsIn {
		s.teardown()
	}
	c.sessionsIn = nil
	c.sessionsOut = nil
}

func (c *conn) handleFrame(f frames.Frame) error {
	defer f.Release()
	if c.log.Enabled(c.ctx, slog.LevelDebug-4) {
		c.log.Log(c.ctx, slog.LevelDebug-4, "amqp recv", "channel", f.Channel, "frame", fmt.Sprintf("%+v", f.Body))
	}
	if f.Type != frames.TypeAMQP {
		return &connError{NewError(CondFramingError, "unexpected SASL frame after open")}
	}
	switch b := f.Body.(type) {
	case *frames.Begin:
		return c.handleBegin(f.Channel, b)
	case *frames.Close:
		if b.Error != nil {
			c.log.Debug("peer closed connection with error", "err", b.Error)
		}
		_ = c.writeFrame(frames.TypeAMQP, 0, &frames.Close{}, nil)
		return &closeRequested{}
	case *frames.Open:
		return &connError{NewError(CondIllegalState, "duplicate open")}
	}
	s, ok := c.sessionsIn[f.Channel]
	if !ok {
		return &connError{NewError(CondIllegalState, fmt.Sprintf("frame %T on unattached channel %d", f.Body, f.Channel))}
	}
	if err := s.handleFrame(f.Body); err != nil {
		var se *sessionError
		if errors.As(err, &se) {
			return c.endSession(s, se.err)
		}
		return err
	}
	return nil
}

func (c *conn) handleBegin(channel uint16, b *frames.Begin) error {
	if b.RemoteChannel != nil {
		return &connError{NewError(CondNotAllowed, "server does not initiate sessions")}
	}
	if _, ok := c.sessionsIn[channel]; ok {
		return &connError{NewError(CondIllegalState, fmt.Sprintf("channel %d already in use", channel))}
	}
	out, ok := c.freeOutChannel()
	if !ok {
		return &connError{NewError(CondResourceLimitExceeded, "no free channels")}
	}
	s := newSession(c, channel, out, b)
	c.sessionsIn[channel] = s
	c.sessionsOut[out] = s

	remote := channel
	handleMax := uint32(1<<32 - 1)
	return c.writeFrame(frames.TypeAMQP, out, &frames.Begin{
		RemoteChannel:  &remote,
		NextOutgoingID: s.nextOutgoingID,
		IncomingWindow: s.incomingWindow,
		OutgoingWindow: DefaultSessionWindow,
		HandleMax:      &handleMax,
	}, nil)
}

func (c *conn) freeOutChannel() (uint16, bool) {
	for ch := uint32(0); ch <= uint32(c.channelMax); ch++ {
		if _, used := c.sessionsOut[uint16(ch)]; !used {
			return uint16(ch), true
		}
	}
	return 0, false
}

// endSession ends s locally, reporting err to the peer.
func (c *conn) endSession(s *Session, err *frames.Error) error {
	s.teardown()
	delete(c.sessionsIn, s.inChannel)
	delete(c.sessionsOut, s.outChannel)
	return c.writeFrame(frames.TypeAMQP, s.outChannel, &frames.End{Error: err}, nil)
}

func (c *conn) writeRaw(b []byte) error {
	_, err := c.bw.Write(b)
	return err
}

func (c *conn) flush() error {
	if c.bw.Buffered() == 0 {
		return nil
	}
	err := c.bw.Flush()
	if c.remoteIdle > 0 {
		c.lastWrite = time.Now()
	}
	return err
}

// writeFrame encodes and writes one frame into the buffered writer without
// copying payload. A nil body writes an empty heartbeat frame.
func (c *conn) writeFrame(typ uint8, channel uint16, body frames.Body, payload []byte) error {
	if c.log.Enabled(c.ctx, slog.LevelDebug-4) && body != nil {
		c.log.Log(c.ctx, slog.LevelDebug-4, "amqp send", "channel", channel, "frame", fmt.Sprintf("%+v", body))
	}
	var err error
	c.writeScratch, err = frames.WriteFrame(c.bw, c.writeScratch, typ, channel, body, payload)
	return err
}

// writeEncodedFrame2 writes a pre-encoded performative followed by two payload
// slices directly to the buffered writer without copying them together.
func (c *conn) writeEncodedFrame2(typ uint8, channel uint16, perf, payload, tail []byte) error {
	return frames.WriteEncodedFrame2(c.bw, typ, channel, perf, payload, tail)
}

type connDataKey struct{}

// ConnData returns a map that lives as long as the connection a link
// context belongs to, for handlers that keep per-connection state such as
// the claims of CBS tokens. It is nil for a context of another origin.
func ConnData(ctx context.Context) *sync.Map {
	m, _ := ctx.Value(connDataKey{}).(*sync.Map)
	return m
}

type hostnameKey struct{}

// ConnHostname returns the hostname the peer of the connection put in its
// open frame, which names the namespace it wants. It is "" before the open
// and for a context of another origin.
func ConnHostname(ctx context.Context) string {
	if data := ConnData(ctx); data != nil {
		if h, ok := data.Load(hostnameKey{}); ok {
			return h.(string)
		}
	}
	return ""
}

type saslIdentityKey struct{}

// SASLIdentity returns the identity authenticated by SASL PLAIN on the
// connection (either the value returned by Server.AuthenticatePlain, or the
// authcid string when AuthenticatePlain is nil). Returns nil if SASL PLAIN
// was not used.
func SASLIdentity(ctx context.Context) any {
	if data := ConnData(ctx); data != nil {
		if id, ok := data.Load(saslIdentityKey{}); ok {
			return id
		}
	}
	return nil
}
