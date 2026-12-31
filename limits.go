package wire

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"time"

	"github.com/stackql/psql-wire/codes"
	psqlerr "github.com/stackql/psql-wire/errors"
	"github.com/stackql/psql-wire/internal/buffer"
	"github.com/stackql/psql-wire/internal/types"
)

const (
	idleSessionTimeoutCode codes.Code = "57P05"
	rejectWriteTimeout                = time.Second
	rejectDrainLimit                  = 64 << 10
)

// errSessionDiscarded is returned after a request panicked: the session state can no longer be
// trusted, so the connection is closed rather than reused.
var errSessionDiscarded = errors.New("session discarded after an internal error")

// MaxConnections caps concurrently served client connections. Connections beyond the cap receive a
// FATAL too_many_connections error and are closed. Zero or a negative value disables the cap.
func MaxConnections(limit int) OptionFn {
	return func(srv *Server) {
		srv.maxConnections = limit
	}
}

// HandshakeTimeout bounds the startup, TLS negotiation, authentication and parameter exchange of a
// new connection. Zero disables the deadline.
func HandshakeTimeout(timeout time.Duration) OptionFn {
	return func(srv *Server) {
		srv.handshakeTimeout = timeout
	}
}

// IdleTimeout closes a session that sends no message for the given duration while no statement is
// running. Zero disables the deadline.
func IdleTimeout(timeout time.Duration) OptionFn {
	return func(srv *Server) {
		srv.idleTimeout = timeout
	}
}

// StatementTimeout bounds each simple query and extended Execute. The request context is cancelled
// when the timeout elapses and the client receives a query_canceled error. Zero disables the bound.
func StatementTimeout(timeout time.Duration) OptionFn {
	return func(srv *Server) {
		srv.statementTimeout = timeout
	}
}

func (srv *Server) connectionContext() context.Context {
	if srv.baseCtx == nil {
		return context.Background()
	}
	return srv.baseCtx
}

func (srv *Server) admit() bool {
	if srv.connSlots == nil {
		return true
	}
	select {
	case srv.connSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (srv *Server) release() {
	if srv.connSlots != nil {
		<-srv.connSlots
	}
}

func (srv *Server) rejectConnection(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(rejectWriteTimeout))
	err := psqlerr.WithSeverity(
		psqlerr.WithCode(errors.New("sorry, too many clients already"), codes.TooManyConnections),
		psqlerr.LevelFatal)
	if ErrorCode(buffer.NewWriter(conn), err) != nil {
		return
	}
	lingerClose(conn)
}

// lingerClose half-closes the connection and drains what the client already sent (typically its
// startup packet). Closing with unread input makes the kernel reset the connection, and the client
// can then discard the error response before reading it.
func lingerClose(conn net.Conn) {
	if half, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(conn, rejectDrainLimit))
}

// recoverConnection contains a panic raised while serving one connection so it cannot take the
// whole server down. The stack is logged server-side only.
func (srv *Server) recoverConnection(conn net.Conn) {
	if recovered := recover(); recovered != nil {
		srv.logger.Errorf("recovered panic while serving a client connection: %v\n%s", recovered, debug.Stack())
		_ = conn.Close()
	}
}

// recoverRequest converts a panic raised while handling one client message into a generic FATAL
// error for that client. The session is then discarded.
func (srv *Server) recoverRequest(conn SQLConnection, t types.ClientMessage, err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}
	srv.logger.Errorf("recovered panic while handling client message %q: %v\n%s", t, recovered, debug.Stack())
	conn.Reset()
	internalErr := errors.New("internal error while processing the request; the session has been closed")
	_ = ErrorCode(conn, psqlerr.WithSeverity(psqlerr.WithCode(internalErr, codes.Internal), psqlerr.LevelFatal))
	*err = errSessionDiscarded
}

func (srv *Server) withHandshakeDeadline(conn net.Conn) {
	if srv.handshakeTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(srv.handshakeTimeout))
	}
}

func (srv *Server) clearHandshakeDeadline(conn net.Conn) {
	if srv.handshakeTimeout > 0 {
		_ = conn.SetDeadline(time.Time{})
	}
}

// readCommand reads the next client message, applying the idle deadline only while waiting.
func (srv *Server) readCommand(conn SQLConnection) (types.ClientMessage, int, error) {
	if srv.idleTimeout <= 0 {
		return conn.ReadTypedMsg()
	}
	_ = conn.SetReadDeadline(time.Now().Add(srv.idleTimeout))
	t, length, err := conn.ReadTypedMsg()
	_ = conn.SetReadDeadline(time.Time{})
	return t, length, err
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (srv *Server) terminateIdleSession(conn SQLConnection) error {
	_ = conn.SetWriteDeadline(time.Now().Add(rejectWriteTimeout))
	return ErrorCode(conn, psqlerr.WithSeverity(
		psqlerr.WithCode(fmt.Errorf("terminating connection due to idle-session timeout"), idleSessionTimeoutCode),
		psqlerr.LevelFatal))
}

func (srv *Server) statementContext(ctx context.Context, t types.ClientMessage) (context.Context, context.CancelFunc) {
	if srv.statementTimeout > 0 && (t == types.ClientSimpleQuery || t == types.ClientExecute) {
		return context.WithTimeout(ctx, srv.statementTimeout)
	}
	return context.WithCancel(ctx)
}

// statementError reports a statement that outlived its context as query_canceled.
func statementError(ctx context.Context, err error) error {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return psqlerr.WithCode(errors.New("canceling statement due to statement timeout"), codes.QueryCanceled)
	case ctx.Err() != nil:
		return psqlerr.WithCode(errors.New("canceling statement due to server shutdown"), codes.AdminShutdown)
	default:
		return err
	}
}

func closeBackend(backend any) {
	if closer, ok := backend.(io.Closer); ok {
		_ = closer.Close()
	}
}
