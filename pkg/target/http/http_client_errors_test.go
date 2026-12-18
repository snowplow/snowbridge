/**
 * Copyright (c) 2020-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */

package http

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/snowplow/snowbridge/v6/pkg/models"
	"github.com/snowplow/snowbridge/v6/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

type failingTransport struct {
	err error
}

func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, f.err
}

func newClientErrorTestDriver(t *testing.T, targetURL string, configure func(*HTTPTargetConfig)) *HTTPTargetDriver {
	t.Helper()
	driver := &HTTPTargetDriver{}
	config := driver.GetDefaultConfiguration().(*HTTPTargetConfig)
	config.URL = targetURL
	if configure != nil {
		configure(config)
	}
	require.NoError(t, driver.InitFromConfig(config))
	return driver
}

func newFailingTransportDriver(t *testing.T, transportErr error) *HTTPTargetDriver {
	t.Helper()
	driver := newClientErrorTestDriver(t, "http://destination.example", nil)
	driver.client.Transport = failingTransport{err: transportErr}
	return driver
}

// writeOneFailingMessage writes one message and returns the error set on it and the error returned by Write.
func writeOneFailingMessage(t *testing.T, driver *HTTPTargetDriver) (*models.ApiError, error) {
	t.Helper()
	writeResult, writeErr := driver.Write(testutil.GetTestMessages(1, `{"message": "Hello Server!!"}`, nil))
	require.Error(t, writeErr)
	require.Len(t, writeResult.Failed, 1)

	var apiErr *models.ApiError
	require.ErrorAs(t, writeResult.Failed[0].GetError(), &apiErr)
	return apiErr, writeErr
}

func hijackAndRespond(rawResponse string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			panic(err)
		}
		_, _ = conn.Write([]byte(rawResponse))
		_ = conn.Close()
	}))
}

func readResetError(localPort int) error {
	return &net.OpError{
		Op:     "read",
		Net:    "tcp",
		Source: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 5), Port: localPort},
		Addr:   &net.TCPAddr{IP: net.IPv4(52, 1, 2, 3), Port: 443},
		Err:    syscall.ECONNRESET,
	}
}

func TestHTTP_Write_ClientError_CategoryFromRealFailure(t *testing.T) {
	slowServer := createTestServerWithResponseCode(&[][]byte{}, &http.Header{}, 200, "", 50)
	defer slowServer.Close()

	plainServer := createTestServer(&[][]byte{})
	defer plainServer.Close()

	untrustedTLSServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer untrustedTLSServer.Close()

	closingServer := hijackAndRespond("")
	defer closingServer.Close()

	malformedResponseServer := hijackAndRespond("garbage\r\n\r\n")
	defer malformedResponseServer.Close()

	badTokenServer := tokenServer()
	defer badTokenServer.Close()

	closedListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddress := closedListener.Addr().String()
	require.NoError(t, closedListener.Close())

	testCases := []struct {
		name                string
		targetURL           string
		configure           func(*HTTPTargetConfig)
		expectedDescription string
	}{
		{
			name:                "timeout",
			targetURL:           slowServer.URL,
			configure:           func(c *HTTPTargetConfig) { c.RequestTimeoutInMillis = 1 },
			expectedDescription: "Request timed out",
		},
		{
			name:      "OAuth token request rejected",
			targetURL: plainServer.URL,
			configure: func(c *HTTPTargetConfig) {
				c.OAuthClient = &OAuthClientConfig{ClientID: "INVALID", TokenURL: badTokenServer.URL}
			},
			expectedDescription: "OAuth token request failed",
		},
		{
			name:                "untrusted server certificate",
			targetURL:           untrustedTLSServer.URL,
			expectedDescription: "TLS certificate verification failed",
		},
		{
			name:                "HTTPS request to plain HTTP server",
			targetURL:           strings.Replace(plainServer.URL, "http://", "https://", 1),
			expectedDescription: "TLS handshake failed",
		},
		{
			name:                "nothing listening",
			targetURL:           "http://" + closedAddress,
			expectedDescription: "Connection failed",
		},
		{
			name:                "server closes without responding",
			targetURL:           closingServer.URL,
			expectedDescription: "Connection closed by destination",
		},
		{
			name:                "malformed response",
			targetURL:           malformedResponseServer.URL,
			expectedDescription: "Invalid response from destination",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			driver := newClientErrorTestDriver(t, tt.targetURL, tt.configure)

			apiErr, _ := writeOneFailingMessage(t, driver)

			assert.Equal(t, tt.expectedDescription, apiErr.SanitisedError())
			assert.Equal(t, "Client failed to complete request", apiErr.Code())
		})
	}
}

func TestHTTP_Write_ClientError_CategoryFromTransportError(t *testing.T) {
	testCases := []struct {
		name                string
		transportErr        error
		expectedDescription string
	}{
		{
			name:                "OAuth token retrieval error",
			transportErr:        &oauth2.RetrieveError{ErrorCode: "invalid_client"},
			expectedDescription: "OAuth token request failed",
		},
		{
			name:                "OAuth JWT key error",
			transportErr:        errors.New("private key should be a PEM or plain PKCS1 or PKCS8; parse error: asn1"),
			expectedDescription: "OAuth token request failed",
		},
		{
			name: "OAuth token request could not connect",
			transportErr: &url.Error{Op: "Post", URL: "https://token.example", Err: &net.OpError{
				Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED,
			}},
			expectedDescription: "OAuth token request failed",
		},
		{
			name: "proxy unreachable",
			transportErr: &net.OpError{Op: "proxyconnect", Net: "tcp", Err: &net.OpError{
				Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED,
			}},
			expectedDescription: "Proxy connection failed",
		},
		{
			name: "unknown host",
			transportErr: &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{
				Err: "no such host", Name: "destination.example", IsNotFound: true,
			}},
			expectedDescription: "DNS lookup failed",
		},
		{
			name:                "TLS alert from server",
			transportErr:        &net.OpError{Op: "remote error", Err: errors.New("tls: handshake failure")},
			expectedDescription: "TLS handshake failed",
		},
		{
			name:                "connection reset",
			transportErr:        readResetError(54321),
			expectedDescription: "Connection closed by destination",
		},
		{
			name:                "HTTP/2 GOAWAY",
			transportErr:        errors.New("http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=NO_ERROR, debug=\"\""),
			expectedDescription: "Connection closed by destination",
		},
		{
			name:                "HTTP/2 stream error",
			transportErr:        errors.New("stream error: stream ID 3; PROTOCOL_ERROR"),
			expectedDescription: "Invalid response from destination",
		},
		{
			name:                "response parse error wrapped by the HTTP/1 transport",
			transportErr:        fmt.Errorf("net/http: HTTP/1.x transport connection broken: %w", errors.New(`bad Content-Length "abc"`)),
			expectedDescription: "Invalid response from destination",
		},
		{
			name:                "invalid request header",
			transportErr:        errors.New(`net/http: invalid header field name "bad header"`),
			expectedDescription: "Invalid request",
		},
		{
			name:                "unrecognised error",
			transportErr:        errors.New("something nobody anticipated"),
			expectedDescription: "Client failed to complete request",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			driver := newFailingTransportDriver(t, tt.transportErr)

			apiErr, _ := writeOneFailingMessage(t, driver)

			assert.Equal(t, tt.expectedDescription, apiErr.SanitisedError())
			assert.Equal(t, "Client failed to complete request", apiErr.Code())
		})
	}
}

func TestHTTP_Write_ClientError_StableAcrossPorts(t *testing.T) {
	firstErr, _ := writeOneFailingMessage(t, newFailingTransportDriver(t, readResetError(54321)))
	secondErr, _ := writeOneFailingMessage(t, newFailingTransportDriver(t, readResetError(60123)))

	assert.Equal(t, firstErr.Code(), secondErr.Code())
	assert.Equal(t, firstErr.SanitisedError(), secondErr.SanitisedError())
}

func TestHTTP_Write_ClientError_KeepsRawError(t *testing.T) {
	rawErr := readResetError(54321)
	driver := newFailingTransportDriver(t, rawErr)

	apiErr, writeErr := writeOneFailingMessage(t, driver)

	assert.Equal(t, "Connection closed by destination", apiErr.SanitisedError())
	assert.Contains(t, apiErr.Error(), rawErr.Error())
	assert.Equal(t,
		fmt.Sprintf(`response status: 'Client failed to complete request' with error details: 'Post "http://destination.example": %s'`, rawErr.Error()),
		writeErr.Error())
}
