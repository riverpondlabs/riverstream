package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
)

// clientOptions is how an admin command reaches a broker: where it is, over
// TLS when its certificate is to be checked, and as who.
type clientOptions struct {
	broker    string
	caFile    string
	certFile  string
	keyFile   string
	user      string
	password  string
	mechanism string
}

// flags adds the options to the command line.
func (o *clientOptions) flags(fs *flag.FlagSet) {
	fs.StringVar(&o.broker, "broker", "127.0.0.1:9092", "the broker's `host:port`")
	fs.StringVar(&o.caFile, "ca", "", "the CA's certificate, a PEM file, that the broker's certificate is checked against (TLS)")
	fs.StringVar(&o.certFile, "client-cert", "", "the client's own certificate, a PEM file (TLS)")
	fs.StringVar(&o.keyFile, "client-key", "", "the client's own key, a PEM file (TLS)")
	fs.StringVar(&o.user, "user", "", "the user to authenticate as (SASL)")
	fs.StringVar(&o.password, "password", "", "the user's password (SASL); RIVERSTREAM_PASSWORD when not given")
	fs.StringVar(&o.mechanism, "sasl-mechanism", kafkaclient.MechanismPlain, "the SASL mechanism: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512")
}

// connect connects to the broker as the options say.
func (o *clientOptions) connect(ctx context.Context) (*kafkaclient.Client, error) {
	var tlsCfg *tls.Config
	if o.caFile != "" || o.certFile != "" {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		if o.caFile != "" {
			pem, err := os.ReadFile(o.caFile)
			if err != nil {
				return nil, fmt.Errorf("reading the CA's certificate: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, usageErrorf("the CA's certificate %s does not read as PEM", o.caFile)
			}
			tlsCfg.RootCAs = pool
		}
		if o.certFile != "" || o.keyFile != "" {
			pair, err := tls.LoadX509KeyPair(o.certFile, o.keyFile)
			if err != nil {
				return nil, fmt.Errorf("reading the client's certificate and key: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{pair}
		}
	}
	if o.user == "" && (o.certFile != "" || o.keyFile != "") {
		// A certificate without a user says nothing of who is meant.
		return nil, usageErrorf("a client certificate is given with no -user to authenticate as")
	}
	c, err := kafkaclient.DialTLS(ctx, o.broker, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("connecting to %s: %w", o.broker, err)
	}
	if o.user != "" {
		password := o.password
		if password == "" {
			password = os.Getenv("RIVERSTREAM_PASSWORD")
		}
		if password == "" {
			_ = c.Close()
			return nil, usageErrorf("-user is given with no -password and no RIVERSTREAM_PASSWORD")
		}
		if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: o.mechanism, User: o.user, Password: password}); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

// parse parses a command line's flags wherever they stand among the
// arguments, as users write them, and returns the arguments that are no
// flag. The standard library stops at the first argument that is no flag,
// which has every flag before the topic's name; this has them anywhere.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") || a == "-" || a == "--" {
			positional = append(positional, a)
			continue
		}
		flags = append(flags, a)
		name := strings.TrimLeft(a, "-")
		// A flag that takes a value and has none in the argument has
		// it in the next one.
		if !strings.Contains(name, "=") && !isBool(fs, name) && i+1 < len(args) {
			i++
			flags = append(flags, args[i])
		}
	}
	if err := fs.Parse(flags); err != nil {
		return nil, err
	}
	return positional, nil
}

// isBool says whether the flag is one that is given or left out, and takes
// no value.
func isBool(fs *flag.FlagSet, name string) bool {
	f := fs.Lookup(name)
	if f == nil {
		return false
	}
	boolean, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && boolean.IsBoolFlag()
}
