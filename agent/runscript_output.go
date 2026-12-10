package agent

import (
	"os"

	"github.com/Alexander4731/Vestrail/kernel"
	actool "github.com/Autumn-27/norma/tool"
)

// captureRunScriptOutput keeps complete task output on disk through both
// evidence compaction and raw archival. Only the bounded display reaches RAM.
func captureRunScriptOutput(tc *actool.ToolContext, path string, compact bool) (string, error) {
	if !compact {
		return actool.CaptureFile(tc, path)
	}
	source, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return "", err
	}
	if info.Size() <= 4096 {
		return actool.CaptureFile(tc, path)
	}
	preview, err := os.CreateTemp("", "vestrail-batch-preview-*.txt")
	if err != nil {
		return "", err
	}
	defer os.Remove(preview.Name())
	merged, compactErr := kernel.CompactBatchOutputTo(preview, source)
	closeErr := preview.Close()
	if compactErr != nil {
		return "", compactErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if merged {
		return actool.CaptureFilePreview(tc, path, preview.Name())
	}
	return actool.CaptureFile(tc, path)
}
