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
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"slices"
	"strings"

	"golang.org/x/oauth2"
)

// Descriptions reported for an HTTP client error, i.e. when no HTTP response arrives.
// They replace the raw Go error, whose addresses, ports and stream IDs differ between
// occurrences of the same failure and so would split it into many distinct errors.
const (
	clientErrorTimeout                  = "Request timed out"
	clientErrorOAuthTokenRequest        = "OAuth token request failed"
	clientErrorProxyConnection          = "Proxy connection failed"
	clientErrorDNSLookup                = "DNS lookup failed"
	clientErrorTLSCertificate           = "TLS certificate verification failed"
	clientErrorTLSHandshake             = "TLS handshake failed"
	clientErrorConnection               = "Connection failed"
	clientErrorConnectionClosed         = "Connection closed by destination"
	clientErrorInvalidResponse          = "Invalid response from destination"
	clientErrorInvalidRequest           = "Invalid request"
	clientErrorFailedToCompleteFallback = "Client failed to complete request"
)

// Message prefixes for errors whose Go types are unexported, checked against every error
// in the chain below the outer *url.Error. Each error is matched by prefix because the
// HTTP/1 transport wraps response-parsing errors in "net/http: HTTP/1.x transport connection broken: %w".
var (
	oauthTokenRequestPrefixes = []string{"oauth2: ", "jws: ", "private key "}
	tlsHandshakePrefixes      = []string{"tls: "}
	connectionClosedPrefixes  = []string{
		"http: server closed idle connection",
		"http2: client connection lost",
		"http2: client conn",
		"http2: server sent GOAWAY",
		"http2: Transport received",
	}
	// "http2: " catches the HTTP/2 errors not claimed by connectionClosedPrefixes,
	// which are checked first.
	invalidResponsePrefixes = []string{
		"malformed HTTP ",
		"net/http: server response headers exceeded",
		"unsupported transfer encoding",
		"bad Content-Length",
		"stream error: ",
		"connection error: ",
		"http2: ",
	}
	invalidRequestPrefixes = []string{"net/http: invalid header ", "stopped after 10 redirects"}
)

// classifyClientError maps an error returned by http.Client.Do to one of the client error
// descriptions. The order of the checks decides the category when several apply: a timeout
// during connection or during a token request reports as clientErrorTimeout.
func classifyClientError(err error) string {
	var outerURLError *url.Error
	errors.As(err, &outerURLError)
	innerMessages := messagesBelowOuterURLError(outerURLError)

	switch {
	case outerURLError != nil && outerURLError.Timeout():
		return clientErrorTimeout
	case isOAuthTokenRequestError(err, outerURLError, innerMessages):
		return clientErrorOAuthTokenRequest
	case hasNetOpError(err, "proxyconnect"):
		return clientErrorProxyConnection
	case hasErrorOfType[*net.DNSError](err):
		return clientErrorDNSLookup
	case hasErrorOfType[*tls.CertificateVerificationError](err):
		return clientErrorTLSCertificate
	case isTLSHandshakeError(err, innerMessages):
		return clientErrorTLSHandshake
	case hasNetOpError(err, "dial"):
		return clientErrorConnection
	case isConnectionClosedError(err, innerMessages):
		return clientErrorConnectionClosed
	case hasErrorOfType[textproto.ProtocolError](err) || anyHasPrefix(innerMessages, invalidResponsePrefixes):
		return clientErrorInvalidResponse
	case anyHasPrefix(innerMessages, invalidRequestPrefixes):
		return clientErrorInvalidRequest
	default:
		return clientErrorFailedToCompleteFallback
	}
}

func isOAuthTokenRequestError(err error, outerURLError *url.Error, innerMessages []string) bool {
	return hasErrorOfType[*oauth2.RetrieveError](err) ||
		anyHasPrefix(innerMessages, oauthTokenRequestPrefixes) ||
		(outerURLError != nil && hasErrorOfType[*url.Error](outerURLError.Err))
}

func isTLSHandshakeError(err error, innerMessages []string) bool {
	return hasNetOpError(err, "remote error", "local error") ||
		hasErrorOfType[tls.RecordHeaderError](err) ||
		errors.Is(err, http.ErrSchemeMismatch) ||
		anyHasPrefix(innerMessages, tlsHandshakePrefixes)
}

func isConnectionClosedError(err error, innerMessages []string) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		hasNetOpError(err, "read", "write") ||
		anyHasPrefix(innerMessages, connectionClosedPrefixes)
}

func hasErrorOfType[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

// hasNetOpError checks the first *net.OpError in the chain only, which is the outermost
// network operation that failed (for example "proxyconnect" around a "dial").
func hasNetOpError(err error, ops ...string) bool {
	var opError *net.OpError
	return errors.As(err, &opError) && slices.Contains(ops, opError.Op)
}

// messagesBelowOuterURLError returns the message of every error wrapped by the outer
// *url.Error, from outermost to innermost, following single-error Unwrap only.
func messagesBelowOuterURLError(outerURLError *url.Error) []string {
	if outerURLError == nil {
		return nil
	}
	var messages []string
	for inner := outerURLError.Err; inner != nil; inner = errors.Unwrap(inner) {
		messages = append(messages, inner.Error())
	}
	return messages
}

func anyHasPrefix(messages []string, prefixes []string) bool {
	for _, message := range messages {
		for _, prefix := range prefixes {
			if strings.HasPrefix(message, prefix) {
				return true
			}
		}
	}
	return false
}
