package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

// pki is a throwaway CA with one server and one client certificate, written as
// PEM files into dir. No key is ever committed.
type pki struct {
	dir                           string
	ca, serverPEM, clientCrt, key string // paths; serverPEM holds the server key and certificate
	rogueCA                       string // a CA that signed none of them
	server                        tls.Certificate
	pool                          *x509.CertPool
}

func newPKI(t *testing.T) pki {
	t.Helper()
	dir := t.TempDir()
	// A broker container runs as another user and must read these test files.
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, blocks ...*pem.Block) string {
		var b bytes.Buffer
		for _, bl := range blocks {
			if err := pem.Encode(&b, bl); err != nil {
				t.Fatal(err)
			}
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	serial := int64(0)
	issue := func(tmpl, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		serial++
		tmpl.SerialNumber = big.NewInt(serial)
		tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
		if parent == nil {
			parent, parentKey = tmpl, key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return cert, key
	}
	newCA := func(name string) (*x509.Certificate, *ecdsa.PrivateKey) {
		return issue(&x509.Certificate{
			Subject: pkix.Name{CommonName: name}, IsCA: true, BasicConstraintsValid: true,
			KeyUsage: x509.KeyUsageCertSign,
		}, nil, nil)
	}
	certBlock := func(c *x509.Certificate) *pem.Block { return &pem.Block{Type: "CERTIFICATE", Bytes: c.Raw} }
	keyBlock := func(k *ecdsa.PrivateKey) *pem.Block {
		der, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	}

	ca, caKey := newCA("offsetkeeper test CA")
	rogue, _ := newCA("offsetkeeper rogue CA")
	srv, srvKey := issue(&x509.Certificate{
		Subject: pkix.Name{CommonName: "broker"}, DNSNames: []string{"localhost", "broker.test"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:    x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca, caKey)
	cli, cliKey := issue(&x509.Certificate{
		Subject:  pkix.Name{CommonName: "cli"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca, caKey)

	p := pki{
		dir:       dir,
		ca:        write("ca.pem", certBlock(ca)),
		serverPEM: write("server.pem", keyBlock(srvKey), certBlock(srv), certBlock(ca)),
		clientCrt: write("client.crt", certBlock(cli)),
		key:       write("client.key", keyBlock(cliKey)),
		rogueCA:   write("rogue.pem", certBlock(rogue)),
		server:    tls.Certificate{Certificate: [][]byte{srv.Raw}, PrivateKey: srvKey},
		pool:      x509.NewCertPool(),
	}
	p.pool.AddCert(ca)
	return p
}

// runCLI runs the CLI once under a bounded context.
func runCLI(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	code = run(ctx, args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestConnFlagValidation(t *testing.T) {
	p := newPKI(t)
	const secret = "hunter2-secret"
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pwFile := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pwFile, []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	scramArgs := []string{"-sasl-mechanism", "scram-sha-512", "-sasl-user", "alice"}
	with := func(base []string, more ...string) []string { return append(append([]string{}, base...), more...) }

	for _, tc := range []struct {
		name, env string
		args      []string
		want      string
	}{
		{"unknown mechanism", secret, []string{"-sasl-mechanism", secret, "-sasl-user", "a"}, "must be plain, scram-sha-256 or scram-sha-512"},
		{"user without mechanism", "", []string{"-sasl-user", "a"}, "need -sasl-mechanism"},
		{"password file without mechanism", "", []string{"-sasl-password-file", pwFile}, "need -sasl-mechanism"},
		{"allow-plaintext without mechanism", "", []string{"-sasl-allow-plaintext"}, "need -sasl-mechanism"},
		{"mechanism without user", secret, []string{"-sasl-mechanism", "plain", "-tls"}, "needs -sasl-user"},
		{"no password", "", scramArgs, passwordEnv},
		{"two password sources", secret, with(scramArgs, "-sasl-password-file", pwFile), "use one"},
		{"empty password file", "", with(scramArgs, "-sasl-password-file", empty), "is empty"},
		{"password given as file path", "", with(scramArgs, "-sasl-password-file", secret), "read -sasl-password-file"},
		{"password flag does not exist", "", with(scramArgs, "-sasl-password", secret), "not defined"},
		{"password flag with equals", "", with(scramArgs, "-sasl-password="+secret), "not defined"},
		{"stray password argument", "", with(scramArgs, secret), "unexpected positional arguments (1)"},
		{"plain without tls", secret, []string{"-sasl-mechanism", "plain", "-sasl-user", "a"}, "-sasl-allow-plaintext"},
		{"cert without key", "", []string{"-tls-cert", p.clientCrt}, "given together"},
		{"key without cert", "", []string{"-tls-key", p.key}, "given together"},
		{"mismatched cert and key", "", []string{"-tls-cert", p.ca, "-tls-key", p.key}, "load -tls-cert and -tls-key"},
		{"missing CA file", "", []string{"-tls-ca", filepath.Join(p.dir, "nope")}, "read -tls-ca"},
		{"CA file without certificate", "", []string{"-tls-ca", p.key}, "no PEM certificate"},
		{"empty CA", "", []string{"-tls-ca", ""}, "-tls-ca must not be empty"},
		{"empty server name", "", []string{"-tls-server-name="}, "-tls-server-name must not be empty"},
		{"empty mechanism", "", []string{"-sasl-mechanism", ""}, "-sasl-mechanism must not be empty"},
	} {
		for _, sub := range []string{"list", "replay"} {
			t.Run(sub+"/"+tc.name, func(t *testing.T) {
				t.Setenv(passwordEnv, tc.env)
				// Nothing listens on port 1: reaching the dial would exit 1, not 2.
				code, _, stderr := runCLI(t, with([]string{"dlq", sub, "-brokers", "127.0.0.1:1", "-topic", "t"}, tc.args...)...)
				if code != 2 || !strings.Contains(stderr, tc.want) {
					t.Errorf("run(%v) = %d, stderr %q; want 2 and %q", tc.args, code, stderr, tc.want)
				}
				if strings.Contains(stderr, secret) {
					t.Errorf("run(%v) leaked the secret: %q", tc.args, stderr)
				}
			})
		}
	}
}

func TestRedact(t *testing.T) {
	for _, secret := range []string{"s3cret", "pa\"ss\\wo\trd"} {
		var b bytes.Buffer
		w := redact(&b, secret)
		q := strconv.Quote(secret)
		msg := []byte("raw " + secret + " quoted " + q[1:len(q)-1] + " end")
		n, err := w.Write(msg)
		if n != len(msg) || err != nil {
			t.Errorf("Write = %d, %v; want %d, nil", n, err, len(msg))
		}
		if want := "raw [redacted] quoted [redacted] end"; b.String() != want {
			t.Errorf("redact(%q) wrote %q, want %q", secret, b.String(), want)
		}
	}
	var b bytes.Buffer
	if w := redact(&b, ""); w != &b {
		t.Error("redact with no secret must return the writer unchanged")
	}
	if _, err := redact(&failWriter{}, "x").Write([]byte("y")); err == nil {
		t.Error("redact swallowed the write error")
	}
}

// seedDLQ produces one dead letter for source topic "src" to topic "dlq".
func seedDLQ(t *testing.T, opts []kgo.Opt) {
	t.Helper()
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	src := &kgo.Record{Topic: "src", Offset: 5}
	rec := &kgo.Record{Topic: "dlq", Key: []byte("k"), Value: []byte("payload"), Headers: dlq.Headers(src, 3, errors.New("boom"))}
	if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

// replayed returns the value of the first record on "src".
func replayed(t *testing.T, opts []kgo.Opt) string {
	t.Helper()
	cl, err := kgo.NewClient(append(opts, kgo.ConsumeTopics("src"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	fs := cl.PollFetches(ctx)
	if err := fs.Err0(); err != nil {
		t.Fatalf("read src: %v", err)
	}
	return string(fs.Records()[0].Value)
}

// listAndReplay checks that both subcommands work with the connection args.
func listAndReplay(t *testing.T, brokers string, connArgs ...string) {
	t.Helper()
	base := append([]string{"-brokers", brokers, "-topic", "dlq"}, connArgs...)
	code, stdout, stderr := runCLI(t, append([]string{"dlq", "list"}, base...)...)
	if code != 0 || !strings.Contains(stdout, "\tsrc\t0\t5\t3\tboom\n") {
		t.Fatalf("list %v = %d, stdout %q, stderr %q; want the dead letter", connArgs, code, stdout, stderr)
	}
	code, stdout, stderr = runCLI(t, append([]string{"dlq", "replay"}, base...)...)
	if code != 0 || !strings.HasPrefix(stdout, "replayed ") {
		t.Fatalf("replay %v = %d, stdout %q, stderr %q; want success", connArgs, code, stdout, stderr)
	}
}

// refused checks that both subcommands exit 1, say want and never print secret.
func refused(t *testing.T, brokers, secret, want string, connArgs ...string) {
	t.Helper()
	for _, sub := range []string{"list", "replay"} {
		args := append([]string{"dlq", sub, "-brokers", brokers, "-topic", "dlq"}, connArgs...)
		code, stdout, stderr := runCLI(t, args...)
		t.Logf("%s: %s", sub, stderr)
		if code != 1 || !strings.Contains(stderr, want) {
			t.Errorf("%s %v = %d, stderr %q; want 1 and %q", sub, connArgs, code, stderr, want)
		}
		if secret != "" && strings.Contains(stdout+stderr, secret) {
			t.Errorf("%s %v leaked the password: %q", sub, connArgs, stdout+stderr)
		}
	}
}

func kfakeCluster(t *testing.T, opts ...kfake.Opt) (*kfake.Cluster, string) {
	t.Helper()
	c, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq", "src")}, opts...)...)
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	return c, strings.Join(c.ListenAddrs(), ",")
}

func TestSASLOverTLS(t *testing.T) {
	const pass = "correct-horse-battery"
	p := newPKI(t)
	for mech, kind := range map[string]string{"plain": "PLAIN", "scram-sha-256": "SCRAM-SHA-256", "scram-sha-512": "SCRAM-SHA-512"} {
		t.Run(mech, func(t *testing.T) {
			c, brokers := kfakeCluster(t, kfake.TLS(&tls.Config{Certificates: []tls.Certificate{p.server}}),
				kfake.EnableSASL(), kfake.Superuser(kind, "alice", pass), kfake.Superuser("PLAIN", "setup", "setup-pass"))
			setup := []kgo.Opt{
				kgo.SeedBrokers(c.ListenAddrs()...), kgo.DialTLSConfig(&tls.Config{RootCAs: p.pool}),
				kgo.SASL(plain.Auth{User: "setup", Pass: "setup-pass"}.AsMechanism()),
			}
			seedDLQ(t, setup)
			sasl := []string{"-sasl-mechanism", mech, "-sasl-user", "alice"}
			good := append([]string{"-tls-ca", p.ca}, sasl...)

			t.Setenv(passwordEnv, pass)
			listAndReplay(t, brokers, good...)
			if got := replayed(t, setup); got != "payload" {
				t.Errorf("replayed value = %q, want %q", got, "payload")
			}
			refused(t, brokers, pass, "pass the CA that issued it with -tls-ca", append([]string{"-tls-ca", p.rogueCA}, sasl...)...)
			refused(t, brokers, pass, "pass the CA that issued it with -tls-ca", append([]string{"-tls"}, sasl...)...)
			refused(t, brokers, pass, "set -tls-server-name", append([]string{"-tls-server-name", "other.test"}, good...)...)
			listAndReplay(t, brokers, append([]string{"-tls-server-name", "broker.test"}, good...)...)

			// The same password from a file, with the trailing newline editors add.
			t.Setenv(passwordEnv, "")
			file := filepath.Join(t.TempDir(), "pw")
			if err := os.WriteFile(file, []byte(pass+"\r\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			listAndReplay(t, brokers, append([]string{"-sasl-password-file", file}, good...)...)

			t.Setenv(passwordEnv, "wrong-password")
			refused(t, brokers, "wrong-password", "SASL authentication failed", good...)
		})
	}
}

func TestPlainWithoutTLSNeedsOptIn(t *testing.T) {
	c, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", "pw-123456"))
	seedDLQ(t, []kgo.Opt{kgo.SeedBrokers(c.ListenAddrs()...), kgo.SASL(plain.Auth{User: "alice", Pass: "pw-123456"}.AsMechanism())})
	t.Setenv(passwordEnv, "pw-123456")
	listAndReplay(t, brokers, "-sasl-mechanism", "plain", "-sasl-user", "alice", "-sasl-allow-plaintext")
	// The broker has no SCRAM user, so it rejects the login.
	refused(t, brokers, "pw-123456", "SASL", "-sasl-mechanism", "scram-sha-512", "-sasl-user", "alice")
}

// A broker writes the text of its own authentication error; if it echoes the
// password back, the CLI must still not print it.
func TestBrokerEchoedPasswordIsRedacted(t *testing.T) {
	const pass = "echo-me-123"
	c, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", pass))
	c.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
		resp.ErrorCode = 58 // SASL_AUTHENTICATION_FAILED
		msg := "bad login: " + string(req.(*kmsg.SASLAuthenticateRequest).SASLAuthBytes)
		resp.ErrorMessage = &msg
		return resp, nil, true
	})
	t.Setenv(passwordEnv, pass)
	args := []string{"-sasl-mechanism", "plain", "-sasl-user", "alice", "-sasl-allow-plaintext"}
	refused(t, brokers, pass, "[redacted]", args...)
	refused(t, brokers, pass, "bad login", args...)
}

func TestMutualTLS(t *testing.T) {
	p := newPKI(t)
	c, brokers := kfakeCluster(t, kfake.TLS(&tls.Config{
		Certificates: []tls.Certificate{p.server}, ClientCAs: p.pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}))
	cert, err := tls.LoadX509KeyPair(p.clientCrt, p.key)
	if err != nil {
		t.Fatal(err)
	}
	setup := []kgo.Opt{kgo.SeedBrokers(c.ListenAddrs()...), kgo.DialTLSConfig(&tls.Config{RootCAs: p.pool, Certificates: []tls.Certificate{cert}})}
	seedDLQ(t, setup)

	listAndReplay(t, brokers, "-tls-ca", p.ca, "-tls-cert", p.clientCrt, "-tls-key", p.key)
	if got := replayed(t, setup); got != "payload" {
		t.Errorf("replayed value = %q, want %q", got, "payload")
	}
	refused(t, brokers, "", "check -tls-cert and -tls-key", "-tls-ca", p.ca)
}
