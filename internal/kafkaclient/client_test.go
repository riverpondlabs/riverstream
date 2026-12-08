package kafkaclient

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A request goes out framed, and its answer comes back by the correlation id
// it was given.
func TestRequestRoundTrip(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	server := make(chan error, 1)
	go func() {
		frame, err := protocol.ReadFrame(serverConn, nil, protocol.FrameLimits{MaxBytes: 1 << 20, Timeout: 5 * time.Second})
		if err != nil {
			server <- err
			return
		}
		if key := int16(binary.BigEndian.Uint16(frame)); key != int16(kmsg.ApiVersions) {
			server <- fmt.Errorf("request key %d, want ApiVersions", key)
			return
		}
		if version := int16(binary.BigEndian.Uint16(frame[2:])); version != 3 {
			server <- fmt.Errorf("request version %d, want 3", version)
			return
		}
		resp := kmsg.NewApiVersionsResponse()
		resp.Version = 3
		body := resp.AppendTo(nil)
		answer := binary.BigEndian.AppendUint32(nil, 0)
		answer = append(answer, body...)
		server <- protocol.Framed(answer).Write(serverConn, protocol.FrameLimits{MaxBytes: 1 << 20, Timeout: 5 * time.Second})
	}()

	c := &Client{conn: clientConn}
	resp, err := c.Request(context.Background(), &kmsg.ApiVersionsRequest{Version: 3})
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if resp.GetVersion() != 3 {
		t.Errorf("the answer is version %d, want 3", resp.GetVersion())
	}
	if err := <-server; err != nil {
		t.Errorf("server: %v", err)
	}
}
