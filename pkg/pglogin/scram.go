// Package pglogin negotiates protected PostgreSQL startup and SCRAM authentication.
package pglogin

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/xdg-go/scram"
)

var errLoginFailure = errors.New("PostgreSQL authentication failed")

type verifiers map[string]scram.StoredCredentials

// Passwords verifies the startup user against precomputed PostgreSQL verifiers.
type Passwords interface {
	Verify(*pgproto3.Backend, string) error
}

func NewPasswords(users map[string]string) (Passwords, error) {
	if len(users) == 0 {
		return nil, errLoginFailure
	}
	out := verifiers{}
	for user, v := range users {
		credential, err := parseVerifier(user, v)
		if err != nil {
			return nil, err
		}
		out[user] = credential
	}
	return out, nil
}

func parseVerifier(user, v string) (scram.StoredCredentials, error) {
	fields := strings.Split(v, "$")
	if user == "" || len(fields) != 3 || fields[0] != "SCRAM-SHA-256" {
		return scram.StoredCredentials{}, errLoginFailure
	}
	count, salt64, _ := strings.Cut(fields[1], ":")
	stored64, server64, _ := strings.Cut(fields[2], ":")
	countN, err := strconv.Atoi(count)
	if err != nil || countN < 4096 || countN > 10000000 {
		return scram.StoredCredentials{}, errLoginFailure
	}
	salt, err := base64.StdEncoding.DecodeString(salt64)
	if err != nil || len(salt) < 16 {
		return scram.StoredCredentials{}, errLoginFailure
	}
	stored, err := base64.StdEncoding.DecodeString(stored64)
	if err != nil || len(stored) != 32 {
		return scram.StoredCredentials{}, errLoginFailure
	}
	server, err := base64.StdEncoding.DecodeString(server64)
	if err != nil || len(server) != 32 {
		return scram.StoredCredentials{}, errLoginFailure
	}
	return scram.StoredCredentials{
		KeyFactors: scram.KeyFactors{Salt: string(salt), Iters: countN},
		StoredKey:  stored, ServerKey: server,
	}, nil
}

func (m verifiers) Verify(pg *pgproto3.Backend, user string) error {
	const mechanism = "SCRAM-SHA-256"
	server, err := scram.SHA256.NewServer(func(name string) (scram.StoredCredentials, error) {
		v, ok := m[user]
		if !ok || name != "" && name != user {
			return scram.StoredCredentials{}, errLoginFailure
		}
		return v, nil
	})
	if err != nil {
		return errLoginFailure
	}
	conversation := server.NewConversation()
	pg.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{mechanism}})
	if pg.Flush() != nil || pg.SetAuthType(pgproto3.AuthTypeSASL) != nil {
		return errLoginFailure
	}
	msg, err := pg.Receive()
	initial, ok := msg.(*pgproto3.SASLInitialResponse)
	if err != nil || !ok || initial.AuthMechanism != mechanism {
		return errLoginFailure
	}
	challenge, err := conversation.Step(string(initial.Data))
	if err != nil || conversation.AuthzID() != "" {
		return errLoginFailure
	}
	pg.Send(&pgproto3.AuthenticationSASLContinue{Data: []byte(challenge)})
	if pg.Flush() != nil || pg.SetAuthType(pgproto3.AuthTypeSASLContinue) != nil {
		return errLoginFailure
	}
	msg, err = pg.Receive()
	answer, ok := msg.(*pgproto3.SASLResponse)
	if err != nil || !ok {
		return errLoginFailure
	}
	final, err := conversation.Step(string(answer.Data))
	if err != nil || !conversation.Valid() {
		return errLoginFailure
	}
	pg.Send(&pgproto3.AuthenticationSASLFinal{Data: []byte(final)})
	return pg.Flush()
}
