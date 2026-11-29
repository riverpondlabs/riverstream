package riverstream

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"time"

	"github.com/riverpondlabs/riverstream/auth"
)

// Listener is where clients reach the broker.
type Listener struct {
	// Name names the listener, in the logs and to Broker.Addr. Empty is
	// the protocol's name.
	Name string
	// Protocol is what the listener speaks: ProtocolKafka. Empty is that.
	Protocol string
	// Addr is the "host:port" the listener binds, with ":0" for any free
	// port.
	Addr string
	// Advertised is the "host:port" clients are told of in metadata, for a
	// broker that clients reach at another address than it binds, as one
	// behind a proxy is. Empty has clients told of the address they
	// connected on.
	Advertised string
	// TLS has the listener served over TLS. With none, the connection is
	// plain.
	TLS *TLSConfig
	// Auth has the listener insist on authentication. With none, anyone may
	// use the broker.
	Auth *auth.Config
	// MaxConnections is how many connections may be open at once over the
	// listener. One over is closed as it comes in. Zero is no limit.
	MaxConnections int
	// DrainFor is how long a shutdown gives the connections to answer the
	// requests they have in hand. A connection with nothing in hand is let
	// go at once. Zero is five seconds.
	DrainFor time.Duration
}

// TLSConfig has a listener served over TLS.
type TLSConfig struct {
	// CertFile and KeyFile are the certificate chain and the private key,
	// each a PEM file.
	CertFile, KeyFile string
	// MinVersion is the oldest TLS version served. Zero is TLS 1.2.
	MinVersion uint16
}

// validate reports what is wrong with the listener's own settings.
func (l Listener) validate() error {
	if l.TLS != nil && (l.TLS.CertFile == "" || l.TLS.KeyFile == "") {
		return fmt.Errorf("riverstream: listener %q is served over TLS and names no certificate and key", l.Name)
	}
	if l.MaxConnections < 0 {
		return fmt.Errorf("riverstream: listener %q has a negative connection limit", l.Name)
	}
	if l.DrainFor < 0 {
		return fmt.Errorf("riverstream: listener %q has a negative drain time", l.Name)
	}
	if l.Auth != nil && l.Auth.Credentials != nil {
		// The credentials are the backend's: a listener that names
		// others has a config the broker did not mean to take.
		return fmt.Errorf("riverstream: listener %q names credentials: the broker's storage holds them", l.Name)
	}
	return nil
}

// tlsConfig loads the certificate and key into a TLS configuration serving
// them.
func (c TLSConfig) tlsConfig() (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("riverstream: the certificate %s and key %s: %w", c.CertFile, c.KeyFile, err)
	}
	version := c.MinVersion
	if version == 0 {
		version = tls.VersionTLS12
	}
	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   version,
		// Clients authenticate with SASL after the handshake, and a
		// certificate of a client's own says nothing of a user: none is
		// asked for.
		ClientAuth: tls.NoClientCert,
	}, nil
}

// tlsListener serves TLS: every connection it hands over has made its
// handshake, so that a client which cannot is refused before the protocol
// reads a byte of it.
type tlsListener struct {
	net.Listener
	cfg     *tls.Config
	timeout time.Duration
}

// Accept takes a connection and makes the TLS handshake on it. A handshake
// that fails or drags on is dropped, and the next connection is waited for:
// one client that cannot handshake is no reason to stop serving.
func (l *tlsListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		tlsConn := tls.Server(conn, l.cfg)
		_ = conn.SetDeadline(time.Now().Add(l.timeout))
		if err := tlsConn.HandshakeContext(context.Background()); err != nil {
			_ = conn.Close()
			continue
		}
		// The protocol sets the deadlines the connection is read under.
		_ = conn.SetDeadline(time.Time{})
		return tlsConn, nil
	}
}
