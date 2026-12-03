package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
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
	f.StringVar(&c.passwordFile, "sasl-password-file", "", "file holding the SASL password; one trailing LF or CRLF is ignored")
	f.BoolVar(&c.allowPlaintext, "sasl-allow-plaintext", false, "allow -sasl-mechanism plain without TLS, which sends the password unencrypted")
	return c
}

// parseFlags parses args into f and reports whether the command may go on. It
// prints its own errors: the flag package quotes the offending argument, which
// may be a misplaced password, and no password file has been read yet.
func parseFlags(f *flag.FlagSet, args []string) bool {
	out, usage := f.Output(), f.Usage
	f.SetOutput(io.Discard)
	f.Usage = func() {}
	err := f.Parse(args)
	f.SetOutput(out)
	f.Usage = usage
	if err == nil {
		return true
	}
	if !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(out, "error: %s\n", flagError(f, err, len(args)-len(f.Args())))
	}
	usage()
	return false
}

// badValue matches the end of the flag package's invalid-value errors.
var badValue = regexp.MustCompile(` for (?:flag )?-([a-z-]+): [^"]*$`)

// flagError rewords a parse error of f so that it names a defined flag or an
// argument position, never what was typed. consumed counts the arguments f took.
func flagError(f *flag.FlagSet, err error, consumed int) string {
	msg := err.Error()
	switch {
	case strings.HasPrefix(msg, "flag needs an argument: "):
		return msg // names a defined flag
	case strings.HasPrefix(msg, "flag provided but not defined: "):
		return fmt.Sprintf("unknown flag at argument %d after %q (not shown: it may be a password)", consumed, f.Name())
	}
	if m := badValue.FindStringSubmatch(msg); m != nil && f.Lookup(m[1]) != nil {
		return "invalid value for -" + m[1]
	}
	// "bad flag syntax" is reported before the argument is taken.
	return fmt.Sprintf("bad flag syntax at argument %d after %q", consumed+1, f.Name())
}

// options checks the connection flags of the parsed f and returns the client
// options they ask for. It also returns the SASL password, even with an error
// once it has been read, so the caller can redact it. Warnings go to warn.
func (c *connFlags) options(f *flag.FlagSet, warn io.Writer) (opts []kgo.Opt, secret string, err error) {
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
	useTLS := c.tls || c.caFile != "" || c.certFile != "" || c.keyFile != "" || c.server != ""

	var mechanism func(pass string) sasl.Mechanism
	switch c.mechanism {
	case "":
		if c.user != "" || c.passwordFile != "" || c.allowPlaintext {
			return nil, "", errors.New("-sasl-user, -sasl-password-file and -sasl-allow-plaintext need -sasl-mechanism")
		}
	case "plain":
		if !useTLS && !c.allowPlaintext {
			return nil, "", errors.New("-sasl-mechanism plain without TLS sends the password unencrypted: add -tls, or -sasl-allow-plaintext to accept that")
		}
		mechanism = func(p string) sasl.Mechanism { return plain.Auth{User: c.user, Pass: p}.AsMechanism() }
	case "scram-sha-256":
		mechanism = func(p string) sasl.Mechanism { return scram.Auth{User: c.user, Pass: p}.AsSha256Mechanism() }
	case "scram-sha-512":
		mechanism = func(p string) sasl.Mechanism { return scram.Auth{User: c.user, Pass: p}.AsSha512Mechanism() }
	default:
		// The value is not echoed: it may be a misplaced password.
		return nil, "", errors.New("-sasl-mechanism must be plain, scram-sha-256 or scram-sha-512")
	}
	// The password is read before any TLS file, so the caller can redact it
	// from whatever those report.
	if mechanism != nil {
		if c.user == "" {
			return nil, "", errors.New("-sasl-mechanism needs -sasl-user")
		}
		if secret, err = c.password(warn); err != nil {
			return nil, "", err
		}
		opts = append(opts, kgo.SASL(quiet{mechanism(secret)}))
	}
	if useTLS {
		cfg, err := c.tlsConfig(warn)
		if err != nil {
			return nil, secret, err
		}
		opts = append(opts, kgo.DialTLSConfig(cfg))
	}
	return opts, secret, nil
}

// pathless drops the file name from a file system error: someone who passed a
// password where a path belongs must not see it echoed.
func pathless(err error) error {
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		return pe.Err
	}
	return err
}

// warnReadable warns when users other than the owner can read the secret file
// given by flagName. Windows permission bits do not say who can read.
func warnReadable(w io.Writer, flagName, path string) {
	fi, err := os.Stat(path)
	if err == nil && runtime.GOOS != "windows" && fi.Mode().Perm()&0o044 != 0 {
		fmt.Fprintf(w, "warning: %s is readable by group or others (mode %04o): consider chmod 600\n", flagName, fi.Mode().Perm())
	}
}

func (c *connFlags) tlsConfig(warn io.Writer) (*tls.Config, error) {
	cfg := &tls.Config{ServerName: c.server, MinVersion: tls.VersionTLS12}
	if c.caFile != "" {
		pem, err := os.ReadFile(c.caFile)
		if err != nil {
			return nil, fmt.Errorf("read -tls-ca: %w", pathless(err))
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("-tls-ca: no PEM certificate found in the file")
		}
	}
	if (c.certFile == "") != (c.keyFile == "") {
		return nil, errors.New("-tls-cert and -tls-key must be given together")
	}
	if c.certFile != "" {
		// Read one by one, not with LoadX509KeyPair: without the path, only
		// the flag name says which file failed.
		certPEM, err := os.ReadFile(c.certFile)
		if err != nil {
			return nil, fmt.Errorf("read -tls-cert: %w", pathless(err))
		}
		keyPEM, err := os.ReadFile(c.keyFile)
		if err != nil {
			return nil, fmt.Errorf("read -tls-key: %w", pathless(err))
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("load -tls-cert and -tls-key: %w", err)
		}
		warnReadable(warn, "-tls-key", c.keyFile)
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func (c *connFlags) password(warn io.Writer) (string, error) {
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
	b, err := os.ReadFile(c.passwordFile)
	if err != nil {
		return "", fmt.Errorf("read -sasl-password-file: %w", pathless(err))
	}
	warnReadable(warn, "-sasl-password-file", c.passwordFile)
	// Exactly one line ending is dropped; a CR with no LF is part of the password.
	pass := string(b)
	if line, ok := strings.CutSuffix(pass, "\n"); ok {
		pass = strings.TrimSuffix(line, "\r")
	}
	if pass == "" {
		return "", errors.New("-sasl-password-file is empty")
	}
	return pass, nil
}

// errSASLExchange stands in for the errors of a SASL exchange, which quote what
// the broker sent.
var errSASLExchange = errors.New("SASL exchange failed: invalid reply from the broker (details omitted)")

// quiet is a SASL mechanism whose exchange fails with errSASLExchange only.
type quiet struct{ sasl.Mechanism }

func (q quiet) Authenticate(ctx context.Context, host string) (sasl.Session, []byte, error) {
	s, first, err := q.Mechanism.Authenticate(ctx, host)
	if err != nil {
		return nil, nil, err // local: nothing has come from the broker yet
	}
	return quietSession{s}, first, nil
}

type quietSession struct{ sasl.Session }

func (q quietSession) Challenge(reply []byte) (bool, []byte, error) {
	done, next, err := q.Session.Challenge(reply)
	if err != nil {
		err = errSASLExchange
	}
	return done, next, err
}

// ownText is err's text without what follows a Kafka error's description. The
// broker writes that part, and one that has seen the password could repeat it
// there in any encoding.
func ownText(err error) string {
	ke, ok := errors.AsType[*kerr.Error](err)
	if !ok {
		return err.Error()
	}
	if before, _, found := strings.Cut(err.Error(), ke.Error()); found {
		return before + ke.Error()
	}
	return ke.Error()
}

// connectHint says which flags to check after a failed first connection.
func connectHint(err error) string {
	switch {
	case errors.Is(err, kerr.SaslAuthenticationFailed), errors.Is(err, errSASLExchange):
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

// redact returns w, hiding secret and its Go-quoted form. Other encodings of it
// are not recognised.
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
