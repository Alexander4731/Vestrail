package tool

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// CaptureFile captures a bounded preview and streams the complete raw archive.
func CaptureFile(tc *ToolContext, source string) (string, error) {
	return captureFile(tc, source)
}

// CaptureFilePreview displays a bounded preview file but archives source, not
// the compacted display. Both files are read with bounded memory.
func CaptureFilePreview(tc *ToolContext, source, previewFile string) (string, error) {
	var displayContext ToolContext
	if tc != nil {
		displayContext = *tc
	}
	displayContext.OutputDir = ""
	preview, err := captureFile(&displayContext, previewFile)
	if err != nil {
		return "", err
	}
	return captureFilePreview(tc, source, &preview)
}

func captureFile(tc *ToolContext, source string) (string, error) {
	return captureFilePreview(tc, source, nil)
}

// captureFile keeps a bounded preview while archiving the complete raw file.
// The caller owns source and may remove it only after this function returns.
func captureFilePreview(tc *ToolContext, source string, display *string) (string, error) {
	file, err := os.Open(source)
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	limit := maxOut(tc)
	if info.Size() <= int64(limit) && display == nil {
		data, err := io.ReadAll(file)
		if err != nil {
			return "", err
		}
		raw := string(data)
		return capturePreviewChecked(tc, raw, cleanDisplayNoise(raw))
	}
	headLimit := limit / 2
	tailLimit := limit / 2
	if tc != nil && tc.OutputDir != "" {
		headLimit = limit * 6 / 10
		tailLimit = limit - headLimit
	}
	head, err := io.ReadAll(io.NewSectionReader(file, 0, int64(headLimit+4)))
	if err != nil {
		return "", err
	}
	tailStart := max(int64(0), info.Size()-int64(tailLimit+4))
	tail, err := io.ReadAll(io.NewSectionReader(file, tailStart, info.Size()-tailStart))
	if err != nil {
		return "", err
	}
	headText, tailText := cutHead(string(head), headLimit), cutTail(string(tail), tailLimit)
	omitted := info.Size() - int64(len(headText)+len(tailText))
	preview := headText + fmt.Sprintf("\n\n... [%d bytes truncated] ...\n\n", omitted) + tailText
	if display != nil {
		preview = *display
	}
	if tc == nil || tc.OutputDir == "" {
		return preview, nil
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return preview, err
	}
	directory, err := filepath.Abs(tc.OutputDir)
	if err != nil {
		return preview, err
	}
	if err := os.MkdirAll(directory, 0755); err != nil {
		return preview, err
	}
	archive, err := os.CreateTemp(directory, "output-*.txt")
	if err != nil {
		return preview, err
	}
	path := archive.Name()
	lines := &lineCounter{}
	written, copyErr := io.Copy(io.MultiWriter(archive, lines), file)
	closeErr := archive.Close()
	if copyErr != nil || closeErr != nil || written != info.Size() {
		_ = os.Remove(path)
		return preview, fmt.Errorf("full raw output was not saved (copied %d of %d bytes): copy=%v close=%v", written, info.Size(), copyErr, closeErr)
	}
	if display == nil {
		preview = cleanDisplayNoise(headText) + fmt.Sprintf("\n\n... [%d bytes omitted from middle] ...\n\n", omitted) + cleanDisplayNoise(tailText)
	}
	return preview + fmt.Sprintf("\n\n... <persisted-output>[Full raw output: %d bytes / %d lines. Full output saved to %s </persisted-output>", written, lines.newlines+1, path), nil
}

type lineCounter struct{ newlines int64 }

func (c *lineCounter) Write(data []byte) (int, error) {
	c.newlines += int64(bytes.Count(data, []byte{'\n'}))
	return len(data), nil
}
