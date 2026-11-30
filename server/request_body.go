package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

const maxJSONBodyBytes = 4 << 20

func readRequestBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	return io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
}

func decode(w http.ResponseWriter, r *http.Request, value any) error {
	return decodeLimited(w, r, value, maxJSONBodyBytes, false)
}

func decodeLimited(w http.ResponseWriter, r *http.Request, value any, limit int64, strict bool) error {
	body, err := readRequestBody(w, r, limit)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return io.EOF
	}
	if !strict {
		return json.Unmarshal(body, value)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func writeBodyDecodeError(w http.ResponseWriter, err error, message string) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeErr(w, http.StatusRequestEntityTooLarge, "请求正文过大")
		return
	}
	writeErr(w, http.StatusBadRequest, message)
}
