package wire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stackql/psql-wire/internal/mock"
	"github.com/stackql/psql-wire/internal/types"
	"github.com/stackql/psql-wire/pkg/sqlbackend"
	"github.com/stackql/psql-wire/pkg/sqldata"
)

type statementRecorder struct {
	mu       sync.Mutex
	executed []string
}

func (r *statementRecorder) callback(_ context.Context, query string) (sqldata.ISQLResultStream, error) {
	query = strings.TrimSpace(query)
	r.mu.Lock()
	r.executed = append(r.executed, query)
	r.mu.Unlock()
	if query == "FAIL" {
		return nil, errors.New("statement failed")
	}
	return okResult(), nil
}

func (r *statementRecorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	executed := r.executed
	r.executed = nil
	return executed
}

func newRecordingServer(t *testing.T) (*statementRecorder, *Server) {
	t.Helper()
	recorder := &statementRecorder{}
	server, err := NewServer(SQLBackendFactory(sqlbackend.NewSimpleSQLBackendFactory(recorder.callback)))
	if err != nil {
		t.Fatal(err)
	}
	return recorder, server
}

func TestSimpleQueryExecutesEveryStatement(t *testing.T) {
	t.Parallel()
	recorder, server := newRecordingServer(t)
	db := openDB(t, TListenAndServe(t, server))
	db.SetMaxOpenConns(1)

	cases := []struct {
		query   string
		want    []string
		wantErr bool
	}{
		{query: "A; B; C", want: []string{"A", "B", "C"}},
		{query: ";; A ;; B ;", want: []string{"A", "B"}},
		{query: "A; FAIL; C", want: []string{"A", "FAIL"}, wantErr: true},
		{query: "D", want: []string{"D"}},
	}
	for _, tc := range cases {
		_, err := db.Exec(tc.query)
		if (err != nil) != tc.wantErr {
			t.Fatalf("query %q: got error %v, want error %t", tc.query, err, tc.wantErr)
		}
		if got := recorder.take(); strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Fatalf("query %q executed %v, want %v", tc.query, got, tc.want)
		}
	}
}

// readUntilReady returns the message types written for one simple-query
// message, up to and including its ReadyForQuery.
func readUntilReady(t *testing.T, client *mock.Client) []types.ServerMessage {
	t.Helper()
	var got []types.ServerMessage
	for {
		typed, _, err := client.ReadTypedMsg()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, typed)
		if typed == types.ServerReady {
			return got
		}
	}
}

func TestSimpleQueryWritesOneReadyForQueryPerMessage(t *testing.T) {
	t.Parallel()
	recorder, server := newRecordingServer(t)
	client := connectMock(t, TListenAndServe(t, server))

	send := func(query string) {
		client.Start(types.ClientSimpleQuery)
		client.AddString(query)
		client.AddNullTerminate()
		if err := client.End(); err != nil {
			t.Fatal(err)
		}
	}

	send("A; B")
	want := []types.ServerMessage{
		types.ServerRowDescription, types.ServerCommandComplete,
		types.ServerRowDescription, types.ServerCommandComplete, types.ServerReady,
	}
	if got := readUntilReady(t, client); !slices.Equal(got, want) {
		t.Fatalf("got messages %c, want %c", got, want)
	}

	send("A; FAIL; C")
	want = []types.ServerMessage{
		types.ServerRowDescription, types.ServerCommandComplete, types.ServerErrorResponse, types.ServerReady,
	}
	if got := readUntilReady(t, client); !slices.Equal(got, want) {
		t.Fatalf("got messages %c, want %c", got, want)
	}

	send("D")
	want = []types.ServerMessage{types.ServerRowDescription, types.ServerCommandComplete, types.ServerReady}
	if got := readUntilReady(t, client); !slices.Equal(got, want) {
		t.Fatalf("got messages %c, want %c", got, want)
	}
	if got := strings.Join(recorder.take(), ","); got != "A,B,A,FAIL,D" {
		t.Fatalf("executed %s", got)
	}
}
