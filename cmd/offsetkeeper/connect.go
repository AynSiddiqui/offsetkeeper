package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// passwordEnv and -sasl-password-file are the only sources of the SASL
// password: a flag value would show in ps and in shell history.
const passwordEnv = "OFFSETKEEPER_SASL_PASSWORD"

const connUsage = "[-tls] [-tls-ca <file>] [-tls-cert <file> -tls-key <file>] [-tls-server-name <name>]\n" +
	"  [-sasl-mechanism <mechanism> -sasl-user <user> [-sasl-password-file <file>] [-sasl-allow-plaintext]]\n\n" +
	"The SASL password is read from " + passwordEnv + " or -sasl-password-file, never from a flag.\n" +
	"Any -tls-* flag turns TLS on."

// connFlags are the connection flags every subcommand that dials takes.
type connFlags struct {
	tls, allowPlaintext               bool
	caFile, certFile, keyFile, server string
	mechanism, user, passwordFile     string
}

func addConnFlags(f *flag.FlagSet) *connFlags {
	c := new(connFlags)
	f.BoolVar(&c.tls, "tls", false, "connect over TLS, verifying brokers with the system root CAs unless -tls-ca is set")
	f.StringVar(&c.caFile, "tls-ca", "", "PEM file of the CAs to trust instead of the system roots")
	f.StringVar(&c.certFile, "tls-cert", "", "PEM client certificate for mutual TLS (with -tls-key)")
	f.StringVar(&c.keyFile, "tls-key", "", "PEM private key, not encrypted, of -tls-cert")
	f.StringVar(&c.server, "tls-server-name", "", "name to verify in every broker certificate (default: the broker's host)")
	f.StringVar(&c.mechanism, "sasl-mechanism", "", "SASL mechanism: plain, scram-sha-256 or scram-sha-512")
	f.StringVar(&c.user, "sasl-user", "", "SASL username")
	f.StringVar(&c.passwordFile, "sasl-password-file", "", "file holding the SASL password; one trailing newline is ignored")
	f.BoolVar(&c.allowPlaintext, "sasl-allow-plaintext", false, "allow -sasl-mechanism plain without TLS, which sends the password unencrypted")
	return c
}

// options checks the connection flags of the parsed f and returns the client
// options they ask for, plus the SASL password (empty without SASL) so the
// caller can redact it.
func (c *connFlags) options(f *flag.FlagSet) ([]kgo.Opt, string, error) {
	// An empty value is most often an unset shell variable. Ignoring it could
	// quietly drop TLS or the intended CA.
	var empty string
	f.Visit(func(fl *flag.Flag) {
		if (strings.HasPrefix(fl.Name, "tls-") || strings.HasPrefix(fl.Name, "sasl-")) && fl.Value.String() == "" {
			empty = fl.Name
		}
	})
	if empty != "" {
		return nil, "", fmt.Errorf("-%s must not be empty", empty)
	}

	var opts []kgo.Opt
	useTLS := c.tls || c.caFile != "" || c.certFile != "" || c.keyFile != "" || c.server != ""
	if useTLS {
		cfg, err := c.tlsConfig()
		if err != nil {
			return nil, "", err
		}
		opts = append(opts, kgo.DialTLSConfig(cfg))
	}

	if c.mechanism == "" {
		if c.user != "" || c.passwordFile != "" || c.allowPlaintext {
			return nil, "", errors.New("-sasl-user, -sasl-password-file and -sasl-allow-plaintext need -sasl-mechanism")
		}
		return opts, "", nil
	}
	switch c.mechanism {
	case "plain":
		if !useTLS && !c.allowPlaintext {
			return nil, "", errors.New("-sasl-mechanism plain without TLS sends the password unencrypted: add -tls, or -sasl-allow-plaintext to accept that")
		}
	case "scram-sha-256", "scram-sha-512":
	default:
		// The value is not echoed: it may be a misplaced password.
		return nil, "", errors.New("-sasl-mechanism must be plain, scram-sha-256 or scram-sha-512")
	}
	if c.user == "" {
		return nil, "", errors.New("-sasl-mechanism needs -sasl-user")
	}
	pass, err := c.password()
	if err != nil {
		return nil, "", err
	}
	switch c.mechanism {
	case "plain":
		opts = append(opts, kgo.SASL(plain.Auth{User: c.user, Pass: pass}.AsMechanism()))
	case "scram-sha-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: c.user, Pass: pass}.AsSha256Mechanism()))
	case "scram-sha-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: c.user, Pass: pass}.AsSha512Mechanism()))
	}
	return opts, pass, nil
}

func (c *connFlags) tlsConfig() (*tls.Config, error) {
	cfg := &tls.Config{ServerName: c.server}
	if c.caFile != "" {
		pem, err := os.ReadFile(c.caFile)
		if err != nil {
			return nil, fmt.Errorf("read -tls-ca: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("-tls-ca %s: no PEM certificate found", c.caFile)
		}
	}
	if (c.certFile == "") != (c.keyFile == "") {
		return nil, errors.New("-tls-cert and -tls-key must be given together")
	}
	if c.certFile != "" {
		cert, err := tls.LoadX509KeyPair(c.certFile, c.keyFile)
		if err != nil {
			return nil, fmt.Errorf("load -tls-cert and -tls-key: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func (c *connFlags) password() (string, error) {
	env := os.Getenv(passwordEnv)
	if c.passwordFile == "" {
		if env == "" {
			return "", fmt.Errorf("no SASL password: set %s or -sasl-password-file", passwordEnv)
		}
		return env, nil
	}
	if env != "" {
		return "", fmt.Errorf("both %s and -sasl-password-file are set: use one", passwordEnv)
	}
	// The path is left out of both errors: someone who passed the password
	// itself here must not see it echoed.
	b, err := os.ReadFile(c.passwordFile)
	if err != nil {
		if pe, ok := errors.AsType[*fs.PathError](err); ok {
			err = pe.Err
		}
		return "", fmt.Errorf("read -sasl-password-file: %w", err)
	}
	pass := strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	if pass == "" {
		return "", errors.New("-sasl-password-file is empty")
	}
	return pass, nil
}

// connectHint says which flags to check after a failed first connection.
func connectHint(err error) string {
	switch {
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return "SASL authentication failed: check -sasl-user, the password and -sasl-mechanism"
	case errors.Is(err, kerr.UnsupportedSaslMechanism), errors.Is(err, kerr.IllegalSaslState):
		return "check that this broker port expects SASL with this -sasl-mechanism"
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return "the broker certificate is for another name: check -brokers or set -tls-server-name"
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return "broker certificate not trusted: pass the CA that issued it with -tls-ca"
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return "broker certificate rejected: check -tls-ca and the certificate's validity"
	}
	// crypto/tls reports an alert sent by the peer as a "remote error" OpError.
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Op == "remote error" {
		return "the broker refused the TLS connection: if it requires a client certificate, check -tls-cert and -tls-key"
	}
	return "check -tls: omit if plaintext, pass if TLS required; a broker that requires SASL or a client certificate needs those flags"
}

// redactor replaces a secret in everything written through it. Each error the
// CLI prints is one Write, so the secret cannot be split across calls.
type redactor struct {
	w io.Writer
	r *strings.Replacer
}

// redact returns w, hiding secret and its Go-quoted form. A broker chooses the
// text of its own error messages, so even the CLI's errors may contain it.
func redact(w io.Writer, secret string) io.Writer {
	if secret == "" {
		return w
	}
	q := strconv.Quote(secret)
	return redactor{w, strings.NewReplacer(secret, "[redacted]", q[1:len(q)-1], "[redacted]")}
}

func (r redactor) Write(p []byte) (int, error) {
	if _, err := io.WriteString(r.w, r.r.Replace(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}
