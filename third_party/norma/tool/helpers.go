package tool

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"
)

const defaultMaxOutput = 30000

var ansiEscapeRE = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)

// cleanDisplayNoise removes ANSI control sequences and carriage-return progress
// overwrites from a display preview. Capture archives the original bytes before
// returning a changed preview.
func cleanDisplayNoise(s string) string {
	if strings.Contains(s, "\x1b[") {
		s = ansiEscapeRE.ReplaceAllString(s, "")
	}
	if strings.ContainsRune(s, '\r') {
		s = strings.ReplaceAll(s, "\r\n", "\n")
		// Collapse carriage-return progress overwrites by keeping only the final
		// segment on lines containing bare '\r'.
		if strings.ContainsRune(s, '\r') {
			lines := strings.Split(s, "\n")
			for i, line := range lines {
				if idx := strings.LastIndexByte(line, '\r'); idx >= 0 {
					lines[i] = line[idx+1:]
				}
			}
			s = strings.Join(lines, "\n")
		}
	}
	return s
}

func maxOut(tc *ToolContext) int {
	if tc != nil && tc.MaxOutputChars > 0 {
		return tc.MaxOutputChars
	}
	return defaultMaxOutput
}

// Capture bounds a tool's textual output for the model. When the output exceeds
// the limit (ToolContext.MaxOutputChars, default 30000) and the host configured
// an OutputDir, the FULL output is written to a file there and a head+tail
// preview + a pointer to that file is returned — so the model sees both opening
// headers and trailing errors/summaries and can read slices on demand (grep/sed)
// instead of losing the overflow. Without an OutputDir it falls back to a
// head+tail truncation of the original bytes (the overflow is discarded).
// Changed previews are also archived even when they fit the limit. An archive
// failure is explicit and falls back to an uncleaned preview. Tools that produce
// potentially large output should return Capture(tc, output) rather than the raw
// string.
//
// The pointer is always an ABSOLUTE path: a relative one only resolves from the
// working directory it was computed against, and the reader is often somewhere
// else — a later command after a `cd`, a resumed session with a different
// WorkingDir, or an out-of-band tool (grep/sed) the model runs itself. Heads and
// tails cut by Capture and truncate() are aligned to UTF-8 rune boundaries, so a
// bounded result never carries a half-encoded character.
func Capture(tc *ToolContext, s string) string {
	return capturePreview(tc, s, cleanDisplayNoise(s))
}

// CapturePreview archives the full raw output before showing a host-computed
// preview. Without an archive directory it retains the ordinary raw preview.
func CapturePreview(tc *ToolContext, raw, preview string) string {
	return capturePreview(tc, raw, cleanDisplayNoise(preview))
}

func capturePreview(tc *ToolContext, s, cleaned string) string {
	preview, err := capturePreviewChecked(tc, s, cleaned)
	if err != nil {
		return preview + fmt.Sprintf("\n\n[output-archive-failed] Full raw output was not saved: %v", err)
	}
	return preview
}

// The string-only Capture API remains unchanged. File-backed execution also
// needs the typed archive failure so it cannot mark lost evidence successful.
func capturePreviewChecked(tc *ToolContext, s, cleaned string) (string, error) {
	max := maxOut(tc)
	if tc == nil || tc.OutputDir == "" {
		return truncate(s, max), nil
	}
	if len(s) <= max && cleaned == s {
		return s, nil
	}
	path, err := spillOutput(tc.OutputDir, s)
	if err != nil {
		return truncate(s, max), err
	}
	preview := cleaned
	if len(cleaned) > max {
		headLen := max * 6 / 10
		tailLen := max - headLen
		head, tail := cutHead(cleaned, headLen), cutTail(cleaned, tailLen)
		omitted := len(cleaned) - len(head) - len(tail)
		if omitted > 0 {
			preview = head + fmt.Sprintf("\n\n... [%d bytes omitted from middle] ...\n\n", omitted) + tail
		} else {
			preview = cutHead(cleaned, max)
		}
	}
	return preview + fmt.Sprintf(
		"\n\n... <persisted-output>[Full raw output: %d bytes / %d lines. Full output saved to %s </persisted-output>",
		len(s), strings.Count(s, "\n")+1, path), nil
}

// alreadyCaptured reports whether s already carries a marker Capture leaves
// behind — a spill pointer or a head+tail truncation notice. It is how a global
// post-tool net recognises output a tool already ran through Capture itself.
//
// A false negative (legitimate text that happens to contain a marker) only means
// the guard fails to re-cap already-large output; it never corrupts. The markers
// are distinctive enough that this is vanishingly rare.
func alreadyCaptured(s string) bool {
	return strings.Contains(s, "<persisted-output>") || strings.Contains(s, "[output-archive-failed]") ||
		strings.Contains(s, "characters truncated]") || strings.Contains(s, "bytes truncated]")
}

// CaptureOnce is Capture with an idempotency guard: output a tool already ran
// through Capture (so it carries a spill pointer or truncation notice) is
// returned unchanged. This lets a single post-tool net cap every tool's output
// without re-truncating or re-spilling what built-in / MCP / custom tools
// already handled themselves. Output within the limit is a no-op either way,
// since Capture returns it unchanged.
func CaptureOnce(tc *ToolContext, s string) string {
	if alreadyCaptured(s) {
		return s
	}
	return Capture(tc, s)
}

func spillOutput(dir, s string) (string, error) {
	// Resolve the directory first: the returned pointer is what the model will
	// read, so it must not depend on anyone's current working directory.
	//
	// A failure here is reported rather than papered over with the relative
	// path. filepath.Abs only fails when dir is relative and os.Getwd fails —
	// i.e. the process's cwd has been deleted, which is precisely when a
	// relative pointer is most useless. Capture's caller falls back to
	// truncate(), which hands the model bounded output instead of a path it
	// cannot resolve.
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return "", err
	}
	// Exclusive creation avoids overwriting an earlier archive after a restart.
	file, err := os.CreateTemp(abs, "output-*.txt")
	if err != nil {
		return "", err
	}
	path := file.Name()
	complete := false
	defer func() {
		if !complete {
			_ = file.Close()
			_ = os.Remove(path)
		}
	}()
	if _, err := file.WriteString(s); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	complete = true
	return path, nil
}

// resolvePath joins a relative path against the working directory.
func resolvePath(tc *ToolContext, p string) string {
	if filepath.IsAbs(p) || tc == nil || tc.WorkingDir == "" {
		return p
	}
	return filepath.Join(tc.WorkingDir, p)
}

// truncate trims s to max bytes, keeping head and tail. Both cuts are aligned to
// rune boundaries (see cutHead/cutTail): slicing bytes blindly can split a
// multi-byte character, and the mojibake then travels into the model's context
// (and into transcripts) as invalid UTF-8.
func truncate(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	half := max / 2
	return cutHead(s, half) + fmt.Sprintf("\n\n... [%d bytes truncated] ...\n\n", len(s)-len(cutHead(s, half))-len(cutTail(s, half))) + cutTail(s, half)
}

// byteSeq is string or []byte: both index to a byte, so the rune-boundary
// primitives below serve either without converting (and allocating) between them.
type byteSeq interface{ string | []byte }

// runeSafeLen returns the largest n <= max with b[:n] ending on a rune boundary.
func runeSafeLen[T byteSeq](b T, max int) int {
	if max <= 0 {
		return 0
	}
	if len(b) <= max {
		return len(b)
	}
	for max > 0 && !utf8.RuneStart(b[max]) {
		max--
	}
	return max
}

// runeSafeStart returns the smallest n with b[n:] starting on a rune boundary,
// i.e. the number of leading UTF-8 continuation bytes to drop. Use it when the
// length is already right and only the boundary is in question — after slicing a
// ring buffer, or seeking a file to an arbitrary byte offset.
func runeSafeStart[T byteSeq](b T) int {
	i := 0
	for i < len(b) && !utf8.RuneStart(b[i]) {
		i++
	}
	return i
}

// cutHead returns the longest prefix of s that is at most max bytes AND ends on a
// rune boundary. max<len(s) is assumed (callers check the length first).
func cutHead(s string, max int) string { return s[:runeSafeLen(s, max)] }

// cutTail returns the longest suffix of s that is at most max bytes AND starts on
// a rune boundary.
func cutTail(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	s = s[len(s)-max:]
	return s[runeSafeStart(s):]
}
