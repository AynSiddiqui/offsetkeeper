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
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestUsageAndFlagValidation(t *testing.T) {
	// Bounded so a missing validation (the CLI would try to connect) fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cases := []struct {
		name string
		args []string
	}{
		{"no args", []string{}},
		{"help flag -h", []string{"-h"}},
		{"help flag --help", []string{"--help"}},
		{"unknown command", []string{"unknown"}},
		{"dlq without subcommand", []string{"dlq"}},
		{"dlq -h", []string{"dlq", "-h"}},
		{"dlq unknown subcommand", []string{"dlq", "unknown"}},

		// dlq list flag errors
		{"list missing all flags", []string{"dlq", "list"}},
		{"list missing topic", []string{"dlq", "list", "-brokers", "localhost:9092"}},
		{"list missing brokers", []string{"dlq", "list", "-topic", "my-dlq"}},
		{"list empty brokers", []string{"dlq", "list", "-brokers", "", "-topic", "my-dlq"}},
		{"list empty topic", []string{"dlq", "list", "-brokers", "localhost:9092", "-topic", ""}},
		{"list extra args", []string{"dlq", "list", "-brokers", "localhost:9092", "-topic", "my-dlq", "extra"}},
		{"list unknown flag", []string{"dlq", "list", "-unknown"}},

		// dlq replay flag errors
		{"replay missing all flags", []string{"dlq", "replay"}},
		{"replay missing topic", []string{"dlq", "replay", "-brokers", "localhost:9092"}},
		{"replay missing brokers", []string{"dlq", "replay", "-topic", "my-dlq"}},
		{"replay empty brokers", []string{"dlq", "replay", "-brokers", "", "-topic", "my-dlq"}},
		{"replay empty topic", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", ""}},
		{"replay partition without offset", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "-partition", "0"}},
		{"replay offset without partition", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "-offset", "0"}},
		{"replay negative partition", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "-partition", "-1", "-offset", "0"}},
		{"replay negative offset", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "-partition", "0", "-offset", "-1"}},
		{"replay partition overflow", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "-partition", "4294967296", "-offset", "0"}},
		{"replay extra args", []string{"dlq", "replay", "-brokers", "localhost:9092", "-topic", "my-dlq", "extra"}},
		{"replay unknown flag", []string{"dlq", "replay", "-unknown"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(ctx, tc.args, &stdout, &stderr)
			if code != 2 {
				t.Fatalf("run(%v) = %d, want exit code 2 (usage/flag error)", tc.args, code)
			}
			if stderr.Len() == 0 {
				t.Fatalf("run(%v) produced empty stderr, want usage message", tc.args)
			}
		})
	}
}

func TestDLQListIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)

	src := &kgo.Record{
		Topic:     "source-topic-1",
		Partition: 0,
		Offset:    42,
		Key:       []byte("test-key"),
		Value:     []byte("test-val"),
	}
	hs := dlq.Headers(src, "g", 3, errors.New("something went wrong"))
	testenv.Produce(t, brokers, &kgo.Record{
		Topic:   topic,
		Key:     src.Key,
		Value:   src.Value,
		Headers: hs,
	})

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{
		"dlq", "list",
		"-brokers", strings.Join(brokers, ","),
		"-topic", topic,
	}, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("run dlq list failed with code %d; stderr: %s", code, stderr.String())
	}

	out := stdout.String()
	wantHeader := "partition\toffset\tsource_topic\tsource_partition\tsource_offset\tattempts\terror\n"
	if !strings.HasPrefix(out, wantHeader) {
		t.Fatalf("stdout does not start with expected header:\ngot:  %q\nwant: %q", out, wantHeader)
	}

	wantEntry := "0\t0\tsource-topic-1\t0\t42\t3\tsomething went wrong\n"
	if !strings.Contains(out, wantEntry) {
		t.Fatalf("stdout does not contain expected entry:\ngot:  %q\nwant: %q", out, wantEntry)
	}
}

func TestDLQReplayIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	brokers := testenv.Brokers(t)
	srcTopic := testenv.Topic(t, brokers, 1)
	dlqTopic := testenv.Topic(t, brokers, 1)

	src1 := &kgo.Record{
		Topic:     srcTopic,
		Partition: 0,
		Offset:    10,
		Key:       []byte("k1"),
		Value:     []byte("v1"),
	}
	testenv.Produce(t, brokers, &kgo.Record{
		Topic:   dlqTopic,
		Key:     src1.Key,
		Value:   src1.Value,
		Headers: dlq.Headers(src1, "g", 2, errors.New("err1")),
	})

	// ReplayOne test
	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{
		"dlq", "replay",
		"-brokers", strings.Join(brokers, ","),
		"-topic", dlqTopic,
		"-partition", "0",
		"-offset", "0",
	}, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("run dlq replay one failed with code %d; stderr: %s", code, stderr.String())
	}
	want := "replayed 1 record(s)\n"
	if stdout.String() != want {
		t.Fatalf("run dlq replay one output = %q, want %q", stdout.String(), want)
	}

	// Verify record reached srcTopic
	recs := testenv.Records(t, brokers, srcTopic)
	if len(recs) != 1 || string(recs[0].Key) != "k1" {
		t.Fatalf("expected 1 replayed record on %s, got %v", srcTopic, recs)
	}

	// ReplayAll test
	src2 := &kgo.Record{
		Topic:     srcTopic,
		Partition: 0,
		Offset:    11,
		Key:       []byte("k2"),
		Value:     []byte("v2"),
	}
	testenv.Produce(t, brokers, &kgo.Record{
		Topic:   dlqTopic,
		Key:     src2.Key,
		Value:   src2.Value,
		Headers: dlq.Headers(src2, "g", 1, errors.New("err2")),
	})

	stdout.Reset()
	stderr.Reset()
	code = run(ctx, []string{
		"dlq", "replay",
		"-brokers", strings.Join(brokers, ","),
		"-topic", dlqTopic,
	}, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("run dlq replay all failed with code %d; stderr: %s", code, stderr.String())
	}
	out := strings.TrimSpace(stdout.String())
	if !strings.HasPrefix(out, "replayed ") || !strings.HasSuffix(out, " record(s)") {
		t.Fatalf("run dlq replay all output = %q, want prefix 'replayed ' and suffix ' record(s)'", out)
	}
	if out == "replayed 0 record(s)" {
		t.Fatalf("run dlq replay all output = %q, want > 0 records", out)
	}
}

func TestEscape(t *testing.T) {
	for in, want := range map[string]string{
		"plain text":   "plain text",
		"a\nb\tc":      `a\nb\tc`,
		"back\\slash":  `back\\slash`,
		"\x1b[31mred":  `\x1b[31mred`,
		"héllo":        "héllo",
		"say \"hi\"\r": `say \"hi\"\r`,
	} {
		if got := escape(in); got != want {
			t.Errorf("escape(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDLQListEscapesFreeText(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	src := &kgo.Record{Topic: "src\ttopic", Partition: 0, Offset: 7}
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Headers: dlq.Headers(src, "g", 2, errors.New("a\nb\tc"))})

	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "list", "-brokers", strings.Join(brokers, ","), "-topic", topic}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run dlq list = %d; stderr: %s", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("output has %d lines, want header + 1 row: %q", len(lines), stdout.String())
	}
	fields := strings.Split(lines[1], "\t")
	if len(fields) != 7 || fields[2] != `src\ttopic` || fields[6] != `a\nb\tc` {
		t.Errorf("row = %q (%d fields), want 7 fields with source_topic %q and error %q", lines[1], len(fields), `src\ttopic`, `a\nb\tc`)
	}
}

func TestListHelpDocumentsEscaping(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"dlq", "list", "-h"}, &stdout, &stderr); code != 2 {
		t.Fatalf("dlq list -h = %d, want 2", code)
	}
	for _, want := range []string{"escaped", "-tls"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("dlq list -h output does not mention %q:\n%s", want, stderr.String())
		}
	}
}

// selfSignedCA writes a self-signed cert for 127.0.0.1 to a PEM file and returns
// the tls.Config a server needs plus the file's path.
func selfSignedCA(t *testing.T) (*tls.Config, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "offsetkeeper test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}, path
}

// -tls dials with the system root CAs. Go reads SSL_CERT_FILE once per process,
// at the first use of the system roots, so the CLI runs in a fresh child
// process with it set before start; a repeat run (-count=2) then still works.
func TestTLSFlag(t *testing.T) {
	serverCfg, caFile := selfSignedCA(t)
	_, otherCA := selfSignedCA(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.TLS(serverCfg), kfake.SeedTopics(1, "dlq"))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(cluster.Close)

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperTLSChild$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), "SSL_CERT_FILE="+caFile, tlsChildEnv+"="+strings.Join(cluster.ListenAddrs(), ","), tlsChildCAEnv+"="+otherCA)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
}

const (
	tlsChildEnv   = "OFFSETKEEPER_TLS_CHILD_BROKERS"
	tlsChildCAEnv = "OFFSETKEEPER_TLS_CHILD_OTHER_CA"
)

// TestHelperTLSChild is TestTLSFlag's child process, not a test of its own.
func TestHelperTLSChild(t *testing.T) {
	brokers := os.Getenv(tlsChildEnv)
	if brokers == "" {
		t.Skip("runs only as the child of TestTLSFlag")
	}
	for _, args := range [][]string{
		{"dlq", "list", "-brokers", brokers, "-topic", "dlq", "-tls"},
		{"dlq", "replay", "-brokers", brokers, "-topic", "dlq", "-tls"},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		var stdout, stderr bytes.Buffer
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Errorf("run %v = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		cancel()
	}
	// The broker's CA is a system root in this process. -tls-ca replaces the
	// system roots, so an unrelated CA there must not accept the broker.
	args := []string{"dlq", "list", "-brokers", brokers, "-topic", "dlq", "-tls-ca", os.Getenv(tlsChildCAEnv)}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	if code := run(ctx, args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "certificate signed by unknown authority") {
		t.Errorf("run %v = %d, stderr %q; want 1 and an unknown authority", args, code, stderr.String())
	}
}

// failWriter accepts ok writes, then fails every one.
type failWriter struct{ ok int }

func (w *failWriter) Write(p []byte) (int, error) {
	if w.ok--; w.ok < 0 {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}

// A stdout that rejects writes is a failed command, not a silent success.
func TestWriteErrorsExitNonzero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	brokers := testenv.Brokers(t)
	empty := testenv.Topic(t, brokers, 1)
	full := testenv.Topic(t, brokers, 1)
	src := testenv.Topic(t, brokers, 1) // replay target
	testenv.Produce(t, brokers, &kgo.Record{Topic: full, Headers: dlq.Headers(&kgo.Record{Topic: src}, "g", 1, errors.New("boom"))})
	b := strings.Join(brokers, ",")

	for name, tc := range map[string]struct {
		ok   int // writes that succeed before the failure
		args []string
	}{
		"list header (empty topic)": {0, []string{"dlq", "list", "-brokers", b, "-topic", empty}},
		"list header (first row)":   {0, []string{"dlq", "list", "-brokers", b, "-topic", full}},
		"list row":                  {1, []string{"dlq", "list", "-brokers", b, "-topic", full}},
		"replay summary (all)":      {0, []string{"dlq", "replay", "-brokers", b, "-topic", empty}},
		"replay summary (one)":      {0, []string{"dlq", "replay", "-brokers", b, "-topic", full, "-partition", "0", "-offset", "0"}},
	} {
		t.Run(name, func(t *testing.T) {
			args := tc.args
			var stderr bytes.Buffer
			if code := run(ctx, args, &failWriter{ok: tc.ok}, &stderr); code != 1 || !strings.Contains(stderr.String(), "disk full") {
				t.Fatalf("run(%v) = %d, stderr %q; want exit 1 and the write error", args, code, stderr.String())
			}
		})
	}
}

// -tls against a plaintext broker must fail fast with exit code 1 naming the brokers and hinting at -tls.
// Plaintext against the plaintext broker still works.
func TestTLSAgainstPlaintextFailsFast(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(cluster.Close)
	brokers := strings.Join(cluster.ListenAddrs(), ",")

	// Plaintext works
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"dlq", "list", "-brokers", brokers, "-topic", "dlq"}, &stdout, &stderr); code != 0 {
		t.Fatalf("plaintext run = %d, want 0; stderr: %s", code, stderr.String())
	}

	// -tls against plaintext returns exit code 1 within the 15s bound
	for _, subcmd := range []string{"list", "replay"} {
		t.Run(subcmd, func(t *testing.T) {
			tctx, tcancel := context.WithTimeout(context.Background(), pingTimeout+5*time.Second)
			defer tcancel()
			start := time.Now()
			var out, errOut bytes.Buffer
			code := run(tctx, []string{"dlq", subcmd, "-brokers", brokers, "-topic", "dlq", "-tls"}, &out, &errOut)
			elapsed := time.Since(start)
			if code != 1 {
				t.Errorf("run dlq %s -tls = %d, want 1; stderr: %s", subcmd, code, errOut.String())
			}
			if elapsed > pingTimeout+2*time.Second {
				t.Errorf("run dlq %s -tls took %v, want within %v bound", subcmd, elapsed, pingTimeout)
			}
			s := errOut.String()
			if !strings.Contains(s, "offsetkeeper:") {
				t.Errorf("stderr = %q, want offsetkeeper: prefix", s)
			}
			if !strings.Contains(s, brokers) {
				t.Errorf("stderr = %q, want brokers %q named", s, brokers)
			}
			if !strings.Contains(s, "-tls") {
				t.Errorf("stderr = %q, want -tls hint", s)
			}
		})
	}
}
