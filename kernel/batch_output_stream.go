package kernel

import (
	"bufio"
	"encoding/json"
	"io"
	"strings"
)

// maxCompactBatchLine bounds parser memory. Larger records remain unchanged.
const maxCompactBatchLine = 1 << 20

// CompactBatchOutputTo preserves every input byte unless contiguous negative
// evidence records can be merged. Neither input nor output is held in memory.
func CompactBatchOutputTo(dst io.Writer, src io.Reader) (bool, error) {
	var pending *EvidenceBatch
	var original string
	count, merged := 0, false
	write := func(data []byte) error {
		n, err := dst.Write(data)
		if err == nil && n != len(data) {
			return io.ErrShortWrite
		}
		return err
	}
	flush := func() error {
		if pending == nil {
			return nil
		}
		var data []byte
		if count > 1 {
			pending.BatchKey = ""
			var err error
			data, err = json.Marshal(pending)
			if err != nil {
				return err
			}
			data = append(data, '\n')
		} else {
			data = []byte(original)
		}
		if err := write(data); err != nil {
			return err
		}
		merged = merged || count > 1
		pending, original, count = nil, "", 0
		return nil
	}
	process := func(line []byte) error {
		var batch EvidenceBatch
		decoder := json.NewDecoder(strings.NewReader(strings.TrimSpace(string(line))))
		decoder.DisallowUnknownFields()
		var trailing any
		complete := decoder.Decode(&batch) == nil && decoder.Decode(&trailing) == io.EOF && batch.Schema == BatchSchemaV1 && ValidateBatch(batch) == nil && batch.Valid && batch.PreconditionOK && batch.Positive == 0 && batch.UniqueCovered > 0 && (batch.RangeStart != 0 || batch.RangeEnd != 0) && batch.UniqueCovered == batch.RangeEnd-batch.RangeStart+1
		if !complete {
			if err := flush(); err != nil {
				return err
			}
			return write(line)
		}
		if MergeNegativeBatch(pending, batch) {
			count++
		} else {
			if err := flush(); err != nil {
				return err
			}
			pending, original, count = &batch, string(line), 1
		}
		return nil
	}
	reader := bufio.NewReaderSize(src, 64<<10)
	line := make([]byte, 0, 64<<10)
	passthrough := false
	for {
		part, readErr := reader.ReadSlice('\n')
		if len(part) > 0 {
			if !passthrough && len(line)+len(part) > maxCompactBatchLine {
				if err := flush(); err != nil {
					return merged, err
				}
				if err := write(line); err != nil {
					return merged, err
				}
				line = line[:0]
				passthrough = true
			}
			if passthrough {
				if err := write(part); err != nil {
					return merged, err
				}
			} else {
				line = append(line, part...)
			}
		}
		if readErr == bufio.ErrBufferFull {
			continue
		}
		if readErr != nil && readErr != io.EOF {
			return merged, readErr
		}
		if !passthrough && len(line) > 0 {
			if err := process(line); err != nil {
				return merged, err
			}
		}
		line, passthrough = line[:0], false
		if readErr == io.EOF {
			break
		}
	}
	if err := flush(); err != nil {
		return merged, err
	}
	return merged, nil
}
