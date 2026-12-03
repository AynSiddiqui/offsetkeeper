package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// No error raised before connecting repeats what was typed, whether the secret
// there is the one in the environment, the one in the password file, or one the
// CLI was never given.
func TestPreConnectErrorsDoNotEchoSecrets(t *testing.T) {
	const canary = "canary-secret-7f3a"
	p := newPKI(t)
	notPEM := filepath.Join(t.TempDir(), canary)
	pwFile := filepath.Join(t.TempDir(), "pw")
	for path, content := range map[string]string{notPEM: "not a certificate", pwFile: canary} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		sub, name, want string
		args            []string
	}{
		{"", "invalid -tls bool", "invalid value for -tls", []string{"-tls=" + canary}},
		{"", "bool value that looks like the end of the message", "invalid value for -tls", []string{"-tls=" + canary + " for flag -topic: x"}},
		{"", "invalid -sasl-allow-plaintext bool", "invalid value for -sasl-allow-plaintext", []string{"-sasl-allow-plaintext=" + canary}},
		{"", "unknown flag", "unknown flag at argument", []string{"-" + canary}},
		{"", "bad flag syntax", "bad flag syntax at argument", []string{"-=" + canary}},
		{"", "missing flag value", "flag needs an argument: -tls-ca", []string{"-tls-ca"}},
		{"", "missing -tls-ca path", "read -tls-ca: no such file", []string{"-tls-ca", canary}},
		{"", "-tls-ca without a certificate", "no PEM certificate", []string{"-tls-ca", notPEM}},
		{"", "missing -tls-cert path", "read -tls-cert: no such file", []string{"-tls-cert", canary, "-tls-key", p.key}},
		{"", "missing -tls-key path", "read -tls-key: no such file", []string{"-tls-cert", p.clientCrt, "-tls-key", canary}},
		{"", "positional", "unexpected positional arguments (1)", []string{canary}},
		{"replay", "invalid -partition", "invalid value for -partition", []string{"-partition", canary}},
		{"replay", "invalid -offset", "invalid value for -offset", []string{"-offset=" + canary}},
	}
	for mode, setup := range map[string]struct {
		env  string
		args []string
	}{
		"secret unknown to the CLI": {},
		"secret in environment":     {env: canary},
		"secret in password file":   {args: []string{"-sasl-password-file", pwFile, "-sasl-mechanism", "scram-sha-512", "-sasl-user", "a"}},
	} {
		for _, sub := range []string{"list", "replay"} {
			for _, tc := range cases {
				if tc.sub != "" && tc.sub != sub {
					continue
				}
				t.Run(mode+"/"+sub+"/"+tc.name, func(t *testing.T) {
					t.Setenv(passwordEnv, setup.env)
					args := append([]string{"dlq", sub, "-brokers", "127.0.0.1:1", "-topic", "t"}, setup.args...)
					code, stdout, stderr := runCLI(t, append(args, tc.args...)...)
					if code != 2 || !strings.Contains(stderr, tc.want) {
						t.Errorf("run(%v) = %d, stderr %q; want 2 and %q", tc.args, code, stderr, tc.want)
					}
					if strings.Contains(stdout+stderr, canary) {
						t.Errorf("run(%v) leaked the secret: %q", tc.args, stdout+stderr)
					}
				})
			}
		}
	}

	// The position stands in for the name of a flag that is not shown.
	for _, arg := range []string{"-nope", "-=nope"} {
		if _, _, stderr := runCLI(t, "dlq", "list", "-brokers", "b", "-topic", "t", arg, "-tls"); !strings.Contains(stderr, `at argument 5 after "dlq list"`) {
			t.Errorf("run with %q: stderr %q, want argument 5", arg, stderr)
		}
	}
	// Command words are echoed, so only the redaction protects these.
	t.Setenv(passwordEnv, canary)
	for _, args := range [][]string{{canary}, {"dlq", canary}} {
		if code, _, stderr := runCLI(t, args...); code != 2 || !strings.Contains(stderr, "[redacted]") || strings.Contains(stderr, canary) {
			t.Errorf("run(%v) = %d, stderr %q; want 2 and the word redacted", args, code, stderr)
		}
	}
}

// Errors after the connection checks repeat -topic; a password file's content is
// redacted there too.
func TestPasswordFileSecretIsRedacted(t *testing.T) {
	const pass = "file-secret-91c2"
	_, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", pass))
	file := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(file, []byte(pass+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(passwordEnv, "")
	for _, sub := range []string{"list", "replay"} {
		code, stdout, stderr := runCLI(t, "dlq", sub, "-brokers", brokers, "-topic", pass,
			"-sasl-mechanism", "plain", "-sasl-user", "alice", "-sasl-allow-plaintext", "-sasl-password-file", file)
		if code != 1 || !strings.Contains(stderr, "[redacted]") || strings.Contains(stdout+stderr, pass) {
			t.Errorf("%s = %d, stderr %q; want 1 and the topic redacted", sub, code, stderr)
		}
	}
}

// A broker writes the text of its authentication errors and has seen the
// password, so it could send it back in a form redaction does not know. None of
// that text may be printed.
func TestBrokerTextIsNotPrinted(t *testing.T) {
	const pass = "echo-me-123"
	encoded := base64.StdEncoding.EncodeToString([]byte(pass))
	echo := "bad login: " + pass + " " + encoded

	for name, tc := range map[string]struct {
		mech, kind, want string
		code             int16
		msg              string
		auth             []byte
		letThrough       int // authentications answered normally first
	}{
		"authentication failed":   {mech: "plain", kind: "PLAIN", code: 58, msg: echo, want: "SASL_AUTHENTICATION_FAILED"},
		"another error code":      {mech: "plain", kind: "PLAIN", code: 29, msg: echo, want: "TOPIC_AUTHORIZATION_FAILED"},
		"on a later connection":   {mech: "plain", kind: "PLAIN", code: 58, msg: echo, letThrough: 1, want: "SASL_AUTHENTICATION_FAILED"},
		"invalid SCRAM challenge": {mech: "scram-sha-512", kind: "SCRAM-SHA-512", auth: []byte("x=" + encoded + ",y=1,z=2"), want: "details omitted"},
	} {
		for _, sub := range []string{"list", "replay"} {
			t.Run(name+"/"+sub, func(t *testing.T) {
				c, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser(tc.kind, "alice", pass))
				var seen atomic.Int32
				c.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					if int(seen.Add(1)) <= tc.letThrough {
						return nil, nil, false
					}
					resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
					resp.ErrorCode, resp.SASLAuthBytes = tc.code, tc.auth
					if tc.msg != "" {
						resp.ErrorMessage = &tc.msg
					}
					return resp, nil, true
				})
				t.Setenv(passwordEnv, pass)
				code, stdout, stderr := runCLI(t, "dlq", sub, "-brokers", brokers, "-topic", "dlq",
					"-sasl-mechanism", tc.mech, "-sasl-user", "alice", "-sasl-allow-plaintext")
				t.Log(stderr)
				if code != 1 || !strings.Contains(stderr, tc.want) {
					t.Errorf("%s = %d, stderr %q; want 1 and %q", sub, code, stderr, tc.want)
				}
				if got := int(seen.Load()); got <= tc.letThrough {
					t.Fatalf("the broker saw %d authentications, want more than %d", got, tc.letThrough)
				}
				for _, bad := range []string{"bad login", pass, encoded} {
					if strings.Contains(stdout+stderr, bad) {
						t.Errorf("%s printed %q from the broker: %q", sub, bad, stderr)
					}
				}
			})
		}
	}
}

func TestPasswordFileLineEndings(t *testing.T) {
	t.Setenv(passwordEnv, "")
	for content, want := range map[string]string{
		"pw": "pw", "pw\n": "pw", "pw\r\n": "pw",
		"pw\r": "pw\r", "pw\n\n": "pw\n", "pw\r\r\n": "pw\r", " pw \n": " pw ",
	} {
		file := filepath.Join(t.TempDir(), "pw")
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := (&connFlags{passwordFile: file}).password(io.Discard)
		if err != nil || got != want {
			t.Errorf("password file %q = %q, %v; want %q", content, got, err, want)
		}
	}
}

func TestSecretFileModeWarning(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no owner-only permission bits")
	}
	const pass = "mode-secret-55"
	_, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", pass))
	p := newPKI(t)
	file := filepath.Join(t.TempDir(), "pw-file-name")
	if err := os.WriteFile(file, []byte(pass), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(passwordEnv, "")
	for mode, warns := range map[os.FileMode]bool{0o600: false, 0o400: false, 0o640: true, 0o604: true, 0o644: true} {
		// Chmod sets the exact mode, whatever the umask.
		for _, path := range []string{file, p.key} {
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
		}
		// The password file: the command still succeeds.
		code, _, stderr := runCLI(t, "dlq", "list", "-brokers", brokers, "-topic", "dlq",
			"-sasl-mechanism", "plain", "-sasl-user", "alice", "-sasl-allow-plaintext", "-sasl-password-file", file)
		want := fmt.Sprintf("warning: -sasl-password-file is readable by group or others (mode %04o)", mode)
		if code != 0 || strings.Contains(stderr, want) != warns || (!warns && stderr != "") {
			t.Errorf("password file mode %04o = %d, stderr %q; want 0, warning %v", mode, code, stderr, warns)
		}
		if strings.Contains(stderr, pass) || strings.Contains(stderr, "pw-file-name") {
			t.Errorf("warning shows the secret or its path: %q", stderr)
		}
		// The client key: nothing listens on port 1, so only the warning matters.
		_, _, stderr = runCLI(t, "dlq", "list", "-brokers", "127.0.0.1:1", "-topic", "dlq", "-tls-cert", p.clientCrt, "-tls-key", p.key)
		want = fmt.Sprintf("warning: -tls-key is readable by group or others (mode %04o)", mode)
		if strings.Contains(stderr, want) != warns {
			t.Errorf("key mode %04o: stderr %q; want warning %v", mode, stderr, warns)
		}
	}
}

// Paths are not printed, so each TLS file error must name its flag.
func TestTLSFileErrorsNameTheFlag(t *testing.T) {
	p := newPKI(t)
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing-file-name")
	locked := filepath.Join(dir, "locked-file-name")
	if err := os.WriteFile(locked, []byte("x"), 0o000); err != nil {
		t.Fatal(err)
	}
	// Root and Windows can read a mode 000 file.
	_, err := os.ReadFile(locked)
	canLock := err != nil

	for flagName, args := range map[string]func(bad string) []string{
		"-tls-ca":   func(bad string) []string { return []string{"-tls-ca", bad} },
		"-tls-cert": func(bad string) []string { return []string{"-tls-cert", bad, "-tls-key", p.key} },
		"-tls-key":  func(bad string) []string { return []string{"-tls-cert", p.clientCrt, "-tls-key", bad} },
	} {
		for name, tc := range map[string]struct{ path, want string }{
			"missing":    {missing, "no such file"},
			"unreadable": {locked, "permission denied"},
		} {
			t.Run(flagName+"/"+name, func(t *testing.T) {
				if name == "unreadable" && !canLock {
					t.Skip("this user can read a mode 000 file")
				}
				code, _, stderr := runCLI(t, append([]string{"dlq", "list", "-brokers", "127.0.0.1:1", "-topic", "t"}, args(tc.path)...)...)
				first, _, _ := strings.Cut(stderr, "\n")
				if want := "error: read " + flagName + ": " + tc.want; code != 2 || !strings.HasPrefix(first, want) {
					t.Errorf("run(%v) = %d, first line %q; want 2 and %q", args(tc.path), code, first, want)
				}
				if strings.Contains(stderr, "file-name") {
					t.Errorf("stderr shows the path: %q", stderr)
				}
			})
		}
	}
}

func TestTLSBelow12Refused(t *testing.T) {
	p := newPKI(t)
	c, brokers := kfakeCluster(t, kfake.TLS(&tls.Config{
		Certificates: []tls.Certificate{p.server}, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11,
	}))
	// The broker does serve TLS 1.1 to a client that allows it.
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.DialTLSConfig(&tls.Config{RootCAs: p.pool, MinVersion: tls.VersionTLS10}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.Ping(ctx); err != nil {
		t.Fatalf("TLS 1.1 client: %v", err)
	}
	refused(t, brokers, "", "protocol version", "-tls-ca", p.ca)
}

// Each TLS flag turns TLS on by itself: the CLI then rejects the test CA, which
// the system roots do not know.
func TestEveryTLSFlagTurnsTLSOn(t *testing.T) {
	p := newPKI(t)
	_, brokers := kfakeCluster(t, kfake.TLS(&tls.Config{Certificates: []tls.Certificate{p.server}}))
	for _, args := range [][]string{
		{"-tls"},
		{"-tls-server-name", "broker.test"},
		{"-tls-cert", p.clientCrt, "-tls-key", p.key},
	} {
		refused(t, brokers, "", "pass the CA that issued it with -tls-ca", args...)
	}
	if code, _, stderr := runCLI(t, "dlq", "list", "-brokers", brokers, "-topic", "dlq", "-tls-ca", p.ca); code != 0 {
		t.Errorf("-tls-ca alone = %d, stderr %q; want 0", code, stderr)
	}
}
