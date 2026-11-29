package agent

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

func (t *ToolSet) taskStateDir() (string, error) {
	if t.taskID <= 0 || (t.artifactDir == "" && t.privateTaskDir == "") {
		return "", fmt.Errorf("当前工具缺少持久任务工作区")
	}
	base := t.artifactDir
	if t.privateTaskDir != "" {
		return filepath.Join(t.privateTaskDir, ".private", strconv.FormatInt(t.taskID, 10)), nil
	}
	name := filepath.Base(base)
	if strings.HasPrefix(name, "i") {
		if id, err := strconv.ParseInt(strings.TrimPrefix(name, "i"), 10, 64); err == nil && id > 0 {
			base = filepath.Dir(base)
		}
	}
	return filepath.Join(base, ".private", strconv.FormatInt(t.taskID, 10)), nil
}
