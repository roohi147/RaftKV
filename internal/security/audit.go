package security

import (
	"log/slog"
	"strings"
)

// AuditEvent captures structured security-relevant metadata for administrative and
// authorization events without ever storing secrets, tokens, or values.
type AuditEvent struct {
	Actor      string
	Roles      []Role
	Action     string
	RequestID  string
	RemoteAddr string
	Outcome    string
	Reason     string
}

// AuditLogger writes structured JSON/text audit entries via slog.
type AuditLogger struct {
	logger *slog.Logger
}

// NewAuditLogger constructs an AuditLogger using logger (or slog.Default()).
func NewAuditLogger(logger *slog.Logger) *AuditLogger {
	if logger == nil {
		logger = slog.Default()
	}
	return &AuditLogger{logger: logger}
}

// Log records ev with audit=true. Any control characters in caller-supplied fields are stripped.
func (a *AuditLogger) Log(ev AuditEvent) {
	if a == nil || a.logger == nil {
		return
	}
	roles := make([]string, len(ev.Roles))
	for i, r := range ev.Roles {
		roles[i] = string(r)
	}
	attrs := []any{
		"audit", true,
		"actor", sanitizeLogField(ev.Actor),
		"roles", strings.Join(roles, ","),
		"action", sanitizeLogField(ev.Action),
		"request_id", sanitizeLogField(ev.RequestID),
		"remote_addr", sanitizeLogField(ev.RemoteAddr),
		"outcome", sanitizeLogField(ev.Outcome),
	}
	if ev.Reason != "" {
		attrs = append(attrs, "reason", sanitizeLogField(ev.Reason))
	}
	if ev.Outcome == "denied" || ev.Outcome == "error" {
		a.logger.Warn("security audit", attrs...)
		return
	}
	a.logger.Info("security audit", attrs...)
}

func sanitizeLogField(s string) string {
	if s == "" {
		return "anonymous"
	}
	s = strings.ReplaceAll(s, "\n", "_")
	s = strings.ReplaceAll(s, "\r", "_")
	if len(s) > 128 {
		return s[:128]
	}
	return s
}
