// Licensed under the Apache License, Version 2.0.

package driver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"

	"github.com/aliyun/aliyun-odps-go-sdk/odps/restclient"
	"github.com/apache/arrow-adbc/go/adbc"
)

var (
	safeDetail    = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	taskErrorCode = regexp.MustCompile(`^(?:FAILED:\s*)?(ODPS-[0-9]{7}):`)
)

// operationError keeps service response text and transport URLs out of the
// ADBC error. Stable identifiers are sufficient to locate a failed request.
func operationError(stage string, err error, instanceID string) adbc.Error {
	result := adbc.Error{Code: adbc.StatusIO, Msg: "MaxCompute: " + stage}
	addDetail(&result, "maxcompute.instance_id", instanceID)
	switch {
	case errors.Is(err, context.Canceled):
		result.Code = adbc.StatusCancelled
		result.Msg += ": canceled"
	case errors.Is(err, context.DeadlineExceeded):
		result.Code = adbc.StatusTimeout
		result.Msg += ": timed out"
	case errors.Is(err, errResultInvalidated):
		result.Code = adbc.StatusInvalidState
		result.Msg += ": statement result was closed or replaced"
	case errors.Is(err, io.ErrUnexpectedEOF):
		result.Msg += ": incomplete Arrow stream"
	default:
		var serviceError restclient.HttpError
		if errors.As(err, &serviceError) {
			result.Code = statusFromHTTP(serviceError.StatusCode)
			result.Msg += fmt.Sprintf(" (HTTP %d)", serviceError.StatusCode)
			addDetail(&result, "maxcompute.request_id", serviceError.RequestId)
			if serviceError.ErrorMessage != nil {
				addDetail(&result, "maxcompute.error_code", serviceError.ErrorMessage.ErrorCode)
			}
		} else if stage == "wait for SQL" {
			if match := taskErrorCode.FindStringSubmatch(err.Error()); match != nil {
				code := match[1]
				addDetail(&result, "maxcompute.error_code", code)
				switch code {
				case "ODPS-0130121", "ODPS-0130161", "ODPS-0130221":
					result.Code = adbc.StatusInvalidArgument
				}
			}
		}
	}
	return result
}

func addDetail(result *adbc.Error, key, value string) {
	if safeDetail.MatchString(value) {
		result.Details = append(result.Details, &adbc.TextErrorDetail{Name: key, Detail: value})
	}
}

func statusFromHTTP(status int) adbc.Status {
	switch status {
	case http.StatusBadRequest:
		return adbc.StatusInvalidArgument
	case http.StatusUnauthorized:
		return adbc.StatusUnauthenticated
	case http.StatusForbidden:
		return adbc.StatusUnauthorized
	case http.StatusNotFound:
		return adbc.StatusNotFound
	default:
		return adbc.StatusIO
	}
}
