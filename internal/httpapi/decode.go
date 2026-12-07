package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"go.opentelemetry.io/otel/attribute"
)

const (
	MaxWriteRequestBytes  = 32 << 20
	maxWriteRequestBytes  = MaxWriteRequestBytes
	maxQueryRequestBytes  = 4 << 20
	maxConfigRequestBytes = 1 << 20
	fastDecodeMaxBytes    = 64 << 10
)

var decodeBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 2048))
	},
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, value any, maxBytes int64) (ok bool) {
	_, span := startAPIPhase(r.Context(), "decode_request")
	var spanErr error
	if span != nil {
		span.SetAttributes(traceRequestAttributes(r, maxBytes)...)
		defer func() {
			span.SetAttributes(attribute.Bool("graphdb.request.decoded", ok))
			endHTTPSpan(span, spanErr)
		}()
	}
	ok, spanErr = decodeSingleJSON(w, r, value, maxBytes, false)
	return ok
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, value any, maxBytes int64) (ok bool) {
	if r.Body == nil || r.ContentLength == 0 {
		return true
	}
	ok, _ = decodeSingleJSON(w, r, value, maxBytes, true)
	return ok
}

func decodeSingleJSON(w http.ResponseWriter, r *http.Request, value any, maxBytes int64, optional bool) (bool, error) {
	if r.Body == nil {
		r.Body = http.NoBody
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if r.ContentLength >= 0 && r.ContentLength <= fastDecodeMaxBytes && r.ContentLength <= maxBytes {
		buf := decodeBufPool.Get().(*bytes.Buffer)
		buf.Reset()
		defer func() {
			if buf.Cap() <= fastDecodeMaxBytes {
				decodeBufPool.Put(buf)
			}
		}()
		if _, err := buf.ReadFrom(r.Body); err != nil {
			return false, writeDecodeError(w, r, err)
		}
		raw := buf.Bytes()
		if isJSONWhitespaceOnly(raw) {
			if optional {
				return true, nil
			}
			return false, writeDecodeError(w, r, io.EOF)
		}
		if err := json.Unmarshal(raw, value); err == nil {
			return true, nil
		}
		// Fall back to streaming decoder on error to preserve exact error messages
		// (including multi-document rejection).
		return decodeSingleJSONFromReader(w, r, bytes.NewReader(raw), value, optional)
	}
	return decodeSingleJSONFromReader(w, r, r.Body, value, optional)
}

func isJSONWhitespaceOnly(data []byte) bool {
	for _, b := range data {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			return false
		}
	}
	return true
}

func decodeSingleJSONFromReader(w http.ResponseWriter, r *http.Request, body io.Reader, value any, optional bool) (bool, error) {
	decoder := json.NewDecoder(body)
	if err := decoder.Decode(value); err != nil {
		if optional && errors.Is(err, io.EOF) {
			return true, nil
		}
		return false, writeDecodeError(w, r, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			writeError(w, http.StatusBadRequest, "request body must contain a single JSON document")
			return false, traceError("request body contains multiple JSON documents")
		}
		return false, writeDecodeError(w, r, err)
	}
	return true, nil
}

func traceRequestAttributes(r *http.Request, maxBytes int64) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.Int64("graphdb.request.max_bytes", maxBytes),
		attribute.String("graphdb.request.content_type", r.Header.Get("Content-Type")),
	}
	if r.ContentLength >= 0 {
		attrs = append(attrs, attribute.Int64("graphdb.request.content_length", r.ContentLength))
	}
	return attrs
}

func writeDecodeError(w http.ResponseWriter, r *http.Request, err error) error {
	if requestErr := r.Context().Err(); requestErr != nil {
		writeRequestError(w, requestErr)
		return requestErr
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeErrorDetail(w, http.StatusRequestEntityTooLarge, ErrorCodeRequestTooLarge, fmt.Sprintf("request body exceeds %d bytes", maxErr.Limit), false, map[string]any{"limit": maxErr.Limit})
		return err
	}
	writeErrorDetail(w, http.StatusBadRequest, ErrorCodeInvalidJSON, err.Error(), false, nil)
	return err
}
