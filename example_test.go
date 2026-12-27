// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package datachannel_test

import (
	"fmt"
	"net"

	"github.com/pion/datachannel"
	"github.com/pion/logging"
	"github.com/pion/sctp"
)

// Example demonstrates using pion/datachannel standalone over an SCTP
// association backed by any net.Conn (such as a DTLS or TCP connection)
// without a WebRTC PeerConnection.
func Example() {
	c0, c1 := net.Pipe()
	defer func() {
		_ = c0.Close()
		_ = c1.Close()
	}()

	loggerFactory := logging.NewDefaultLoggerFactory()

	type assocResult struct {
		assoc *sctp.Association
		err   error
	}
	serverCh := make(chan assocResult, 1)
	go func() {
		a, err := sctp.ServerWithOptions(
			sctp.WithNetConn(c1),
			sctp.WithLoggerFactory(loggerFactory),
		)
		serverCh <- assocResult{assoc: a, err: err}
	}()

	clientAssoc, err := sctp.ClientWithOptions(
		sctp.WithNetConn(c0),
		sctp.WithLoggerFactory(loggerFactory),
	)
	if err != nil {
		panic(err)
	}
	defer func() { _ = clientAssoc.Close() }()

	serverRes := <-serverCh
	if serverRes.err != nil {
		panic(serverRes.err)
	}
	serverAssoc := serverRes.assoc
	defer func() { _ = serverAssoc.Close() }()

	acceptedCh := make(chan *datachannel.DataChannel, 1)
	errCh := make(chan error, 1)
	go func() {
		dc, acceptErr := datachannel.Accept(serverAssoc, &datachannel.Config{
			LoggerFactory: loggerFactory,
		})
		if acceptErr != nil {
			errCh <- acceptErr
			return
		}
		acceptedCh <- dc
	}()

	clientDC, err := datachannel.Dial(clientAssoc, 100, &datachannel.Config{
		ChannelType:   datachannel.ChannelTypeReliable,
		Label:         "standalone-example",
		LoggerFactory: loggerFactory,
	})
	if err != nil {
		panic(err)
	}
	defer func() { _ = clientDC.Close() }()

	var serverDC *datachannel.DataChannel
	select {
	case serverDC = <-acceptedCh:
	case acceptErr := <-errCh:
		panic(acceptErr)
	}
	defer func() { _ = serverDC.Close() }()

	if _, err = clientDC.WriteDataChannel([]byte("hello standalone"), true); err != nil {
		panic(err)
	}

	buf := make([]byte, 1024)
	n, isString, err := serverDC.ReadDataChannel(buf)
	if err != nil {
		panic(err)
	}

	fmt.Printf("label=%s isString=%v payload=%s\n", serverDC.Config.Label, isString, string(buf[:n]))
	// Output:
	// label=standalone-example isString=true payload=hello standalone
}
