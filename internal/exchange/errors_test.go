package exchange

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestExchangeErrorClassifiers(t *testing.T) {
	ambig500 := fmt.Errorf("exchange: ambiguous POST /fapi/v1/order HTTP 500 (retry aborted to prevent duplicate order): %w",
		&APIError{HTTPStatusCode: 500, Msg: "internal"})
	if !IsUncertainOrderError(ambig500) {
		t.Fatal("wrapped HTTP 500 ambiguous POST must be uncertain")
	}
	if !IsUncertainOrderError(errors.New("exchange: ambiguous POST /fapi/v1/order HTTP 500: boom")) {
		t.Fatal("plain HTTP 500 ambiguous POST string must be uncertain")
	}
	if !IsUncertainOrderError(&APIError{HTTPStatusCode: 503, Msg: "unavailable"}) {
		t.Fatal("HTTP 503 must be uncertain")
	}
	if !IsUncertainOrderError(&APIError{HTTPStatusCode: 400, Code: -1021, Msg: "timestamp"}) {
		t.Fatal("-1021 must be uncertain")
	}
	if !IsUncertainOrderError(context.DeadlineExceeded) {
		t.Fatal("DeadlineExceeded must be uncertain")
	}
	if IsUncertainOrderError(&APIError{HTTPStatusCode: 400, Code: -2010, Msg: "insufficient balance"}) {
		t.Fatal("HTTP 400 -2010 must be definite rejection")
	}

	if !IsOrderNotFoundError(&APIError{HTTPStatusCode: 400, Code: -2013, Msg: "Order does not exist"}) {
		t.Fatal("-2013 must match IsOrderNotFoundError")
	}
	if !IsOrderNotFoundError(errors.New("APIError code=-2011: Unknown order sent")) {
		t.Fatal("-2011 unknown order must match IsOrderNotFoundError")
	}
	if !IsImmediateTriggerError(&APIError{HTTPStatusCode: 400, Code: -2021, Msg: "Order would immediately trigger"}) {
		t.Fatal("-2021 must match IsImmediateTriggerError")
	}
	if !IsGTXPostOnlyError(&APIError{HTTPStatusCode: 400, Code: -5022, Msg: "Due to the order could not be executed as maker"}) {
		t.Fatal("-5022 must match IsGTXPostOnlyError")
	}
	if !IsGTXPostOnlyError(errors.New("Post-Only order rejected")) {
		t.Fatal("post-only text must match IsGTXPostOnlyError")
	}
}
