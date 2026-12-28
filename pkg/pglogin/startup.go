package pglogin

import (
	"context"
	"crypto/tls"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgproto3"
)

// Login exposes verified TLS state and the password challenge on this connection.
type Login interface {
	TLS() tls.ConnectionState
	Verify(Passwords) (string, error)
	Reject()
}
type login struct {
	pg    *pgproto3.Backend
	state tls.ConnectionState
	user  string
}

func (l *login) TLS() tls.ConnectionState { return l.state }
func (l *login) Verify(p Passwords) (string, error) {
	if p == nil || p.Verify(l.pg, l.user) != nil {
		return "", errLoginFailure
	}
	return l.user, nil
}
func (l *login) Reject() {
	l.pg.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "authentication failed"})
	_ = l.pg.Flush()
}

// StartTLS requires the PostgreSQL SSLRequest and a v3 startup packet.
// The caller sets an I/O deadline and must authenticate before serving SQL.
func StartTLS(ctx context.Context, raw net.Conn, conf *tls.Config) (net.Conn, []byte, Login, error) {
	if conf == nil {
		return nil, nil, nil, errLoginFailure
	}
	var ssl [8]byte
	if _, err := io.ReadFull(raw, ssl[:]); err != nil || ssl != [8]byte{0, 0, 0, 8, 4, 210, 22, 47} {
		return nil, nil, nil, errLoginFailure
	}
	if _, err := raw.Write([]byte("S")); err != nil {
		return nil, nil, nil, errLoginFailure
	}
	conn := tls.Server(raw, conf)
	if conn.HandshakeContext(ctx) != nil {
		return nil, nil, nil, errLoginFailure
	}
	pg := pgproto3.NewBackend(conn, conn)
	const maxBodyBytes = 64 << 10
	pg.SetMaxBodyLen(maxBodyBytes)
	msg, err := pg.ReceiveStartupMessage()
	startup, ok := msg.(*pgproto3.StartupMessage)
	if err != nil || !ok || startup.ProtocolVersion != 196608 {
		return nil, nil, nil, errLoginFailure
	}
	packet, err := startup.Encode(nil)
	if err != nil {
		return nil, nil, nil, errLoginFailure
	}

	user := startup.Parameters["user"]
	if user == "" {
		return nil, nil, nil, errLoginFailure
	}
	return conn, packet, &login{pg, conn.ConnectionState(), user}, nil
}
