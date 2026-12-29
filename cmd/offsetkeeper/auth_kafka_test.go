package main

import (
	"context"
	"crypto/tls"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// TestAuthKafka runs dlq list and replay against Apache Kafka over SASL_SSL
// (SCRAM-SHA-512) and mutual TLS. It starts compose.auth.yaml itself, because
// the broker needs the certificates the test generates:
//
//	OFFSETKEEPER_AUTH_KAFKA=1 go test -race -count=1 -run TestAuthKafka -v ./cmd/offsetkeeper/
//
// It needs Docker and the ports 29092-29094; COMPOSE_PROJECT_NAME is honoured.
func TestAuthKafka(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_AUTH_KAFKA") != "1" {
		t.Skip("set OFFSETKEEPER_AUTH_KAFKA=1 to run (needs Docker)")
	}
	const (
		plaintext = "localhost:29092"
		scramAddr = "localhost:29093"
		mtlsAddr  = "localhost:29094"
		user      = "cli"
		pass      = "kafka-test-password"
	)
	p := newPKI(t)
	compose := func(args ...string) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", "../../compose.auth.yaml"}, args...)...)
		cmd.Env = append(os.Environ(), "OFFSETKEEPER_AUTH_CERTS="+p.dir)
		return cmd.CombinedOutput()
	}
	t.Cleanup(func() {
		if t.Failed() {
			out, _ := compose("logs", "--tail=100") // best effort diagnostics
			t.Logf("broker logs:\n%s", out)
		}
		if out, err := compose("down", "-v"); err != nil {
			t.Errorf("compose down: %v\n%s", err, out)
		}
	})
	if out, err := compose("up", "-d"); err != nil {
		t.Fatalf("compose up: %v\n%s", err, out)
	}

	// try reports whether a client with opts gets an answer from the broker.
	try := func(opts ...kgo.Opt) bool {
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return cl.Ping(ctx) == nil
	}
	testenv.Eventually(t, 90*time.Second, func() bool { return try(kgo.SeedBrokers(plaintext)) }, "the broker to start")

	admCl, err := kgo.NewClient(kgo.SeedBrokers(plaintext))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admCl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	altered, err := kadm.NewClient(admCl).AlterUserSCRAMs(ctx, nil, []kadm.UpsertSCRAM{
		{User: user, Mechanism: kadm.ScramSha512, Iterations: 4096, Password: pass},
	})
	if err == nil {
		err = altered.Error()
	}
	if err != nil {
		t.Fatalf("create SCRAM user: %v", err)
	}
	testenv.Eventually(t, 30*time.Second, func() bool { // the credential reaches the listener asynchronously
		return try(kgo.SeedBrokers(scramAddr), kgo.DialTLSConfig(&tls.Config{RootCAs: p.pool}), kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()))
	}, "the SCRAM user to be usable")

	testenv.Eventually(t, 60*time.Second, func() bool { // a cold broker creates __consumer_offsets lazily
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := kadm.NewClient(admCl).FetchOffsets(ctx, testenv.Group(t))
		return err == nil
	}, "a group coordinator")

	// newDLQ returns a DLQ topic holding one dead letter, and its source topic.
	brokers := []string{plaintext}
	newDLQ := func(t *testing.T) (dlqTopic, srcTopic string) {
		srcTopic, dlqTopic = testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
		src := &kgo.Record{Topic: srcTopic, Offset: 5}
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Value: []byte("payload"), Headers: dlq.Headers(src, "g", 3, errors.New("boom"))})
		return dlqTopic, srcTopic
	}

	scramArgs := []string{"-sasl-mechanism", "scram-sha-512", "-sasl-user", user, "-tls-ca", p.ca}
	mtlsArgs := []string{"-tls-ca", p.ca, "-tls-cert", p.clientCrt, "-tls-key", p.key}

	for name, tc := range map[string]struct {
		addr string
		args []string
	}{
		"SASL_SSL SCRAM-SHA-512": {scramAddr, scramArgs},
		"mutual TLS":             {mtlsAddr, mtlsArgs},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(passwordEnv, pass)
			dlqTopic, srcTopic := newDLQ(t)
			base := append([]string{"-brokers", tc.addr, "-topic", dlqTopic}, tc.args...)

			code, stdout, stderr := runCLI(t, append([]string{"dlq", "list"}, base...)...)
			if code != 0 || !strings.Contains(stdout, "\t"+srcTopic+"\t0\t5\t3\tboom\n") {
				t.Fatalf("list = %d, stdout %q, stderr %q; want the dead letter", code, stdout, stderr)
			}
			code, stdout, stderr = runCLI(t, append([]string{"dlq", "replay"}, base...)...)
			if code != 0 || stdout != "replayed 1 record(s)\n" {
				t.Fatalf("replay = %d, stdout %q, stderr %q; want 1 replayed", code, stdout, stderr)
			}
			recs := testenv.Records(t, brokers, srcTopic)
			if len(recs) != 1 || string(recs[0].Value) != "payload" {
				t.Errorf("source topic = %v, want the one replayed payload", recs)
			}
			// The replay checkpoint: a second full replay finds nothing left.
			code, stdout, stderr = runCLI(t, append([]string{"dlq", "replay"}, base...)...)
			if code != 0 || stdout != "replayed 0 record(s)\n" {
				t.Errorf("second replay = %d, stdout %q, stderr %q; want 0 replayed", code, stdout, stderr)
			}
		})
	}

	for name, tc := range map[string]struct {
		addr, pass, want string
		args             []string
	}{
		"wrong password": {scramAddr, "not-the-password", "SASL authentication failed", scramArgs},
		"untrusted CA on SASL_SSL": {scramAddr, pass, "pass the CA that issued it with -tls-ca",
			[]string{"-sasl-mechanism", "scram-sha-512", "-sasl-user", user, "-tls-ca", p.rogueCA}},
		"untrusted CA on mTLS": {mtlsAddr, "", "pass the CA that issued it with -tls-ca",
			[]string{"-tls-ca", p.rogueCA, "-tls-cert", p.clientCrt, "-tls-key", p.key}},
		"missing client cert":  {mtlsAddr, "", "check -tls-cert and -tls-key", []string{"-tls-ca", p.ca}},
		"no SASL on SASL port": {scramAddr, "", "SASL", []string{"-tls-ca", p.ca}},
		"mechanism the broker does not offer": {scramAddr, pass, "expects SASL with this -sasl-mechanism",
			[]string{"-sasl-mechanism", "scram-sha-256", "-sasl-user", user, "-tls-ca", p.ca}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(passwordEnv, tc.pass)
			refused(t, tc.addr, tc.pass, tc.want, tc.args...)
		})
	}

	t.Run("broker error text is omitted", func(t *testing.T) {
		t.Setenv(passwordEnv, "not-the-password")
		_, _, stderr := runCLI(t, append([]string{"dlq", "list", "-brokers", scramAddr, "-topic", "dlq"}, scramArgs...)...)
		// Kafka 4.4 appends "Authentication failed during authentication due to invalid credentials ...".
		if !strings.Contains(stderr, "SASL_AUTHENTICATION_FAILED") || strings.Contains(stderr, "invalid credentials") {
			t.Errorf("stderr = %q, want the error code without the broker's message", stderr)
		}
	})
}
