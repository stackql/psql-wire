package pglogin_test

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/stackql/psql-wire/pkg/pglogin"
)

func TestRejectCleartextStartup(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	if err := server.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = client.Write([]byte{0, 0, 0, 8, 0, 3, 0, 0}) }()
	if _, _, login, err := pglogin.StartTLS(context.Background(), server, &tls.Config{MinVersion: tls.VersionTLS12}); err == nil || login != nil {
		t.Fatal("accepted plaintext")
	}
}
func TestRejectInvalidVerifiers(t *testing.T) {
	for _, users := range []map[string]string{nil, {"alice": "plain"}, {"alice": "SCRAM-SHA-256$1:bad$bad:bad"}, {"": "invalid"}} {
		if _, err := pglogin.NewPasswords(users); err == nil {
			t.Fatal("accepted invalid verifier")
		}
	}
}
