// Copyright observIQ, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chronicleexporter

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNewHTTPTransport(t *testing.T) {
	t.Run("default config enables the HTTP/2 health check", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		require.Equal(t, 30*time.Second, cfg.HTTP2ReadIdleTimeout)
		require.Equal(t, 15*time.Second, cfg.HTTP2PingTimeout)

		transport := newHTTPTransport(cfg)
		require.True(t, transport.ForceAttemptHTTP2)
		require.Equal(t, cfg.HTTPResponseHeaderTimeout, transport.ResponseHeaderTimeout)
		require.NotNil(t, transport.HTTP2)
		require.Equal(t, 30*time.Second, transport.HTTP2.SendPingTimeout)
		require.Equal(t, 15*time.Second, transport.HTTP2.PingTimeout)
	})

	t.Run("custom timeouts", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		cfg.HTTP2ReadIdleTimeout = 5 * time.Second
		cfg.HTTP2PingTimeout = 2 * time.Second

		transport := newHTTPTransport(cfg)
		require.NotNil(t, transport.HTTP2)
		require.Equal(t, 5*time.Second, transport.HTTP2.SendPingTimeout)
		require.Equal(t, 2*time.Second, transport.HTTP2.PingTimeout)
	})

	t.Run("read idle timeout of 0 disables the HTTP/2 health check", func(t *testing.T) {
		cfg := createDefaultConfig().(*Config)
		cfg.HTTP2ReadIdleTimeout = 0

		transport := newHTTPTransport(cfg)
		require.Nil(t, transport.HTTP2)
	})
}

// blackholeConn is a net.Conn that can be switched to behave like a connection
// whose peer silently went away: writes are accepted and dropped, reads block
// and nothing closes the connection. This is what an established TCP flow
// looks like when a stateful device on the path loses its state.
type blackholeConn struct {
	net.Conn

	blackholed atomic.Bool
	closed     chan struct{}
	closeOnce  sync.Once
}

func (c *blackholeConn) Read(b []byte) (int, error) {
	for {
		if c.blackholed.Load() {
			<-c.closed
			return 0, net.ErrClosed
		}
		n, err := c.Conn.Read(b)
		if c.blackholed.Load() {
			// Drop whatever arrived after the connection was black-holed
			continue
		}
		return n, err
	}
}

func (c *blackholeConn) Write(b []byte) (int, error) {
	if c.blackholed.Load() {
		select {
		case <-c.closed:
			return 0, net.ErrClosed
		default:
			return len(b), nil
		}
	}
	return c.Conn.Write(b)
}

func (c *blackholeConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// blackholeDialer hands out blackholeConns and keeps track of them.
type blackholeDialer struct {
	mu    sync.Mutex
	conns []*blackholeConn
}

func (d *blackholeDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	bc := &blackholeConn{Conn: conn, closed: make(chan struct{})}
	d.mu.Lock()
	d.conns = append(d.conns, bc)
	d.mu.Unlock()
	return bc, nil
}

func (d *blackholeDialer) dialed() []*blackholeConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*blackholeConn(nil), d.conns...)
}

// newBlackholeTestClient starts an HTTP/2 server and returns a client that uses
// the exporter's transport to talk to it through a blackholeDialer.
func newBlackholeTestClient(t *testing.T, cfg *Config) (*http.Client, *blackholeDialer, string) {
	t.Helper()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dialer := &blackholeDialer{}
	transport := newHTTPTransport(cfg)
	transport.Proxy = nil
	transport.DialContext = dialer.DialContext
	transport.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		for _, conn := range dialer.dialed() {
			_ = conn.Close()
		}
	})

	return &http.Client{Transport: transport}, dialer, srv.URL
}

func doTestRequest(client *http.Client, url string) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 {
		return http.ErrNotSupported
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func TestHTTPTransportDropsBlackholedConnection(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.HTTPResponseHeaderTimeout = 5 * time.Second
	cfg.HTTP2ReadIdleTimeout = 200 * time.Millisecond
	cfg.HTTP2PingTimeout = 200 * time.Millisecond

	client, dialer, url := newBlackholeTestClient(t, cfg)

	require.NoError(t, doTestRequest(client, url))
	conns := dialer.dialed()
	require.Len(t, conns, 1)

	// The peer goes away without the connection being closed or reset.
	conns[0].blackholed.Store(true)

	// The health check ping is not answered, the connection must be closed
	// without any request having to fail first.
	select {
	case <-conns[0].closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "black-holed connection was not closed by the HTTP/2 health check")
	}

	// The next request dials a new connection instead of using the dead one.
	require.NoError(t, doTestRequest(client, url))
	require.Len(t, dialer.dialed(), 2)
}

func TestHTTPTransportDropsBlackholedConnectionWithRequestInFlight(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	// Longer than the health check, so only the health check can end the request.
	cfg.HTTPResponseHeaderTimeout = 30 * time.Second
	cfg.HTTP2ReadIdleTimeout = 200 * time.Millisecond
	cfg.HTTP2PingTimeout = 200 * time.Millisecond

	client, dialer, url := newBlackholeTestClient(t, cfg)

	require.NoError(t, doTestRequest(client, url))
	conns := dialer.dialed()
	require.Len(t, conns, 1)

	conns[0].blackholed.Store(true)

	// The request is written to the dead connection and never answered. It
	// fails as soon as the health check closes the connection.
	start := time.Now()
	require.Error(t, doTestRequest(client, url))
	require.Less(t, time.Since(start), 5*time.Second)

	select {
	case <-conns[0].closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "black-holed connection was not closed by the HTTP/2 health check")
	}

	require.NoError(t, doTestRequest(client, url))
	require.Len(t, dialer.dialed(), 2)
}

func TestHTTPTransportKeepsBlackholedConnectionWithoutHealthCheck(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.HTTPResponseHeaderTimeout = 200 * time.Millisecond
	cfg.HTTP2ReadIdleTimeout = 0

	client, dialer, url := newBlackholeTestClient(t, cfg)

	require.NoError(t, doTestRequest(client, url))
	conns := dialer.dialed()
	require.Len(t, conns, 1)

	conns[0].blackholed.Store(true)

	// Without the health check every request times out waiting for the
	// response headers and the dead connection is used again for the next one.
	for i := 0; i < 3; i++ {
		require.ErrorContains(t, doTestRequest(client, url), "timeout awaiting response headers")
	}
	require.Len(t, dialer.dialed(), 1)
	select {
	case <-conns[0].closed:
		require.FailNow(t, "black-holed connection was closed although the health check is disabled")
	default:
	}
}
