package exchange

import (
	"context"
	"errors"
	"net"
	"strings"
)

// IsUncertainOrderError reports whether an order placement, cancel, or query error leaves
// exchange state ambiguous (requiring reconciliation before releasing tracking or retrying).
func IsUncertainOrderError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		if apiErr.HTTPStatusCode == 500 || apiErr.HTTPStatusCode == 502 || apiErr.HTTPStatusCode == 503 || apiErr.HTTPStatusCode == 504 || apiErr.HTTPStatusCode == 408 {
			return true
		}
		if apiErr.Code == -1007 || apiErr.Code == -1006 || apiErr.Code == -1001 || apiErr.Code == -1021 {
			return true
		}
		if apiErr.HTTPStatusCode >= 400 && apiErr.HTTPStatusCode < 500 {
			return false
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "http 500") ||
		strings.Contains(msg, "http 502") ||
		strings.Contains(msg, "http 503") ||
		strings.Contains(msg, "http 504") ||
		strings.Contains(msg, "ambiguous") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "unknown status")
}

// IsOrderNotFoundError reports whether Binance returned -2013/-2011 (order does not exist / unknown order).
func IsOrderNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && (apiErr.Code == -2013 || apiErr.Code == -2011) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "-2013") ||
		strings.Contains(msg, "Order does not exist") ||
		strings.Contains(msg, "Unknown order")
}

// IsImmediateTriggerError reports whether Binance rejected a conditional stop with -2021.
func IsImmediateTriggerError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Code == -2021 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "-2021") || strings.Contains(msg, "immediately trigger")
}

// IsGTXPostOnlyError reports whether Binance rejected a post-only LIMIT order (e.g. -5022).
func IsGTXPostOnlyError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Code == -5022 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "-5022") ||
		strings.Contains(msg, "post only") ||
		strings.Contains(msg, "post-only") ||
		strings.Contains(msg, "would immediately match") ||
		strings.Contains(msg, "cross spread")
}
