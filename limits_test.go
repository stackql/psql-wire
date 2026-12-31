package wire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stackql/psql-wire/internal/mock"
	"github.com/stackql/psql-wire/internal/types"
	"github.com/stackql/psql-wire/pkg/sqlbackend"
	"github.com/stackql/psql-wire/pkg/sqldata"
)

func okResult() sqldata.ISQLResultStream {
	return sqldata.NewSimpleSQLResultStream(sqldata.NewSQLResult(nil, 0, 0, nil))
}

func connectMock(t *testing.T, address *net.TCPAddr) *mock.Client {
	t.Helper()
	conn, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := mock.NewClient(conn)
	client.Handshake(t)
	client.Authenticate(t)
	client.ReadyForQuery(t)
	return client
}

// readErrorCode reads an ErrorResponse and returns its SQLSTATE.
func readErrorCode(t *testing.T, client *mock.Client) string {
	t.Helper()
	got, _, err := client.ReadTypedMsg()
	if err != nil {
		t.Fatal(err)
	}
	if got != types.ServerErrorResponse {
		t.Fatalf("got message %q, want error response", got)
	}
	var code string
	for {
		field, err := client.GetBytes(1)
		if err != nil {
			t.Fatal(err)
		}
		if field[0] == 0 {
			return code
		}
		value, err := client.GetString()
		if err != nil {
			t.Fatal(err)
		}
		if field[0] == byte(errFieldSQLState) {
			code = value
		}
	}
}

func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(conn); err != nil {
		t.Fatalf("connection was not closed by the server: %v", err)
	}
}

func openDB(t *testing.T, address *net.TCPAddr) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d sslmode=disable", address.IP, address.Port))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func pqCode(err error) string {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return string(pqErr.Code)
	}
	return ""
}

func TestMaxConnectionsRejectsBeyondCapAndReleasesSlots(t *testing.T) {
	t.Parallel()
	server, err := NewServer(SimpleQuery(func(context.Context, string, DataWriter) error { return nil }), MaxConnections(1))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)

	first, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	client := mock.NewClient(first)
	client.Handshake(t)
	client.Authenticate(t)
	client.ReadyForQuery(t)

	rejected, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.Close()
	if code := readErrorCode(t, mock.NewClient(rejected)); code != "53300" {
		t.Fatalf("got SQLSTATE %q, want 53300", code)
	}
	expectClosed(t, rejected)

	client.Close(t)
	db := openDB(t, address)
	deadline := time.Now().Add(5 * time.Second)
	for db.Ping() != nil {
		if time.Now().After(deadline) {
			t.Fatal("connection slot was not released")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestMaxConnectionsRejectionReachesClientThatSentStartup(t *testing.T) {
	t.Parallel()
	server, err := NewServer(SimpleQuery(func(context.Context, string, DataWriter) error { return nil }), MaxConnections(1))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)

	held, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	holder := mock.NewClient(held)
	holder.Handshake(t)
	holder.Authenticate(t)
	holder.ReadyForQuery(t)
	defer holder.Close(t)

	rejected, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.Close()
	client := mock.NewClient(rejected)
	client.Handshake(t)
	// Give the server time to close before the client reads, as a real client might.
	time.Sleep(200 * time.Millisecond)
	if code := readErrorCode(t, client); code != "53300" {
		t.Fatalf("got SQLSTATE %q, want 53300", code)
	}
}

func TestHandshakeTimeoutClosesSilentClients(t *testing.T) {
	t.Parallel()
	server, err := NewServer(SimpleQuery(func(context.Context, string, DataWriter) error { return nil }),
		HandshakeTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)

	silent, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	if _, err = silent.Write([]byte{0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, silent)
	if err = openDB(t, address).Ping(); err != nil {
		t.Fatalf("server did not recover its slot after a stalled handshake: %v", err)
	}
}

func TestIdleTimeoutTerminatesIdleSessions(t *testing.T) {
	t.Parallel()
	server, err := NewServer(SimpleQuery(func(context.Context, string, DataWriter) error { return nil }),
		IdleTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)
	conn, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := mock.NewClient(conn)
	client.Handshake(t)
	client.Authenticate(t)
	client.ReadyForQuery(t)
	if code := readErrorCode(t, client); code != string(idleSessionTimeoutCode) {
		t.Fatalf("got SQLSTATE %q, want %s", code, idleSessionTimeoutCode)
	}
	expectClosed(t, conn)
}

func TestStatementTimeoutCancelsExecutionAndKeepsSession(t *testing.T) {
	t.Parallel()
	var cancelled atomic.Int32
	backend := sqlbackend.NewSimpleSQLBackendFactory(func(ctx context.Context, query string) (sqldata.ISQLResultStream, error) {
		if query == "SLOW" {
			<-ctx.Done()
			cancelled.Add(1)
			return nil, ctx.Err()
		}
		return okResult(), nil
	})
	server, err := NewServer(SQLBackendFactory(backend), StatementTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)
	db := openDB(t, address)
	db.SetMaxOpenConns(1)

	for _, statement := range []string{"SLOW", "SLOW"} {
		if _, err = db.Exec(statement); pqCode(err) != "57014" {
			t.Fatalf("got %v, want query_canceled", err)
		}
	}
	if _, err = db.Exec("FAST"); err != nil {
		t.Fatalf("session unusable after a statement timeout: %v", err)
	}
	if cancelled.Load() != 2 {
		t.Fatalf("execution context was cancelled %d times, want 2", cancelled.Load())
	}

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	statement, err := conn.PrepareContext(context.Background(), "SLOW")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = statement.Exec(); pqCode(err) != "57014" {
		t.Fatalf("extended execute got %v, want query_canceled", err)
	}
}

func TestServerCloseCancelsRunningStatements(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	backend := sqlbackend.NewSimpleSQLBackendFactory(func(ctx context.Context, _ string) (sqldata.ISQLResultStream, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	server, err := NewServer(SQLBackendFactory(backend))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(listener) //nolint:errcheck
	address := listener.Addr().(*net.TCPAddr)
	client := connectMock(t, address)
	client.Start(types.ClientSimpleQuery)
	client.AddString("SLOW")
	client.AddNullTerminate()
	if err = client.End(); err != nil {
		t.Fatal(err)
	}
	<-started
	closed := make(chan struct{})
	go func() {
		_ = server.Close()
		close(closed)
	}()
	if code := readErrorCode(t, client); code != "57P01" {
		t.Fatalf("got SQLSTATE %q, want admin_shutdown", code)
	}
	client.ReadyForQuery(t)
	client.Close(t)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("server close did not complete")
	}
}

type closingBackend struct {
	sqlbackend.ISQLBackend
	closed *atomic.Int32
}

func (b closingBackend) Close() error {
	b.closed.Add(1)
	return nil
}

type closingFactory struct{ closed *atomic.Int32 }

func (f closingFactory) NewSQLBackend() (sqlbackend.ISQLBackend, error) {
	return closingBackend{
		ISQLBackend: sqlbackend.NewSimpleSQLBackend(func(_ context.Context, query string) (sqldata.ISQLResultStream, error) {
			if query == "BOOM" {
				var missing map[string]int
				missing["x"]++
			}
			return okResult(), nil
		}),
		closed: f.closed,
	}, nil
}

func TestRequestPanicDiscardsOnlyTheOffendingSession(t *testing.T) {
	t.Parallel()
	var closed atomic.Int32
	server, err := NewServer(SQLBackendFactory(closingFactory{closed: &closed}), MaxConnections(2))
	if err != nil {
		t.Fatal(err)
	}
	address := TListenAndServe(t, server)

	bystander := openDB(t, address)
	bystander.SetMaxOpenConns(1)
	if _, err = bystander.Exec("FAST"); err != nil {
		t.Fatal(err)
	}

	conn, err := net.Dial("tcp", address.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := mock.NewClient(conn)
	client.Handshake(t)
	client.Authenticate(t)
	client.ReadyForQuery(t)
	client.Start(types.ClientSimpleQuery)
	client.AddString("BOOM")
	client.AddNullTerminate()
	if err = client.End(); err != nil {
		t.Fatal(err)
	}
	if code := readErrorCode(t, client); code != "XX000" {
		t.Fatalf("got SQLSTATE %q, want internal_error", code)
	}
	expectClosed(t, conn)

	if _, err = bystander.Exec("FAST"); err != nil {
		t.Fatalf("other session failed after a panic: %v", err)
	}
	if _, err = openDB(t, address).Exec("FAST"); err != nil {
		t.Fatalf("new session failed after a panic: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for closed.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("discarded session backend was not closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
