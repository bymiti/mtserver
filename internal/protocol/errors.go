package protocol

import "fmt"

// Code is a machine-readable error code carried by an error message.
type Code string

// Error codes. Fatal codes end the connection after the error is sent.
const (
	CodeBadFrame           Code = "bad_frame"           // fatal: undecodable frame or message
	CodeFrameTooLarge      Code = "frame_too_large"     // fatal: frame over the receiver's limit
	CodeProtocolViolation  Code = "protocol_violation"  // fatal: valid message at the wrong time
	CodeUnsupportedVersion Code = "unsupported_version" // fatal: no common protocol version
	CodeResumeRejected     Code = "resume_rejected"     // fatal: session cannot be resumed
	CodeNotFound           Code = "not_found"           // unknown target or name
	CodeForbidden          Code = "forbidden"           // not allowed for this session
	CodeRateLimited        Code = "rate_limited"        // too many messages; retry later
	CodeBadRequest         Code = "bad_request"         // the request body is wrong
	CodeInternal           Code = "internal"            // the server failed
)

// MaxErrorTextLen is the longest error text, in bytes.
const MaxErrorTextLen = 1024

// ErrorBody is the body of an error message.
type ErrorBody struct {
	Code    Code   // what went wrong
	Text    string // optional human-readable explanation
	Details any    // optional extra data, such as the supported versions
}

func (e ErrorBody) Error() string {
	if e.Text == "" {
		return string(e.Code)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Text)
}

// NewError returns an error message. replyTo is the request it answers, or
// 0. id is the sender's next session message ID, or 0 for an error that
// belongs to the connection, such as a failed handshake; an error that
// answers a request always has an ID. It fails when the code is empty or the
// code or text is too long.
func NewError(id, replyTo uint64, e ErrorBody) (Message, error) {
	return checked(Message{Kind: KindError, ID: id, ReplyTo: replyTo, Body: e.Body()}, ParseError)
}

// Body returns e as an error message body, leaving out empty optional keys.
func (e ErrorBody) Body() map[string]any {
	body := map[string]any{"code": string(e.Code)}
	if e.Text != "" {
		body["message"] = e.Text
	}
	if e.Details != nil {
		body["details"] = e.Details
	}
	return body
}

// ParseError reads an error message. Codes not listed here are accepted, so
// newer servers can add codes.
func ParseError(m Message) (ErrorBody, error) {
	f := bodyFields(m, KindError)
	e := ErrorBody{
		Code: Code(f.str("code", true, MaxNameLen)),
		Text: f.str("message", false, MaxErrorTextLen),
	}
	if v, ok := f.get("details", false); ok {
		e.Details = v
	}
	return e, f.err
}
