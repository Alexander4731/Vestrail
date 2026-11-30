package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	pgdb "github.com/Alexander4731/Vestrail/db"
)

type taskFileDeleteJournal struct {
	Version       int              `json:"version"`
	TaskID        int64            `json:"task_id"`
	ExplorationID int64            `json:"exploration_id,omitempty"`
	Moves         []stagedTaskPath `json:"moves"`
}

func recoverTaskFileDeleteStages(ctx context.Context, dataDir string, pg *pgdb.DB) error {
	parent := filepath.Join(dataDir, ".delete-staging")
	entries, err := os.ReadDir(parent)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "task-") {
			continue
		}
		root := filepath.Join(parent, entry.Name())
		raw, err := os.ReadFile(filepath.Join(root, "journal.json"))
		var journal taskFileDeleteJournal
		if err == nil {
			err = json.Unmarshal(raw, &journal)
		}
		if err == nil && !validTaskFileDeleteJournal(dataDir, root, journal) {
			err = fmt.Errorf("invalid task delete journal")
		}
		if err != nil {
			log.Printf("[task-delete] 保留暂存目录 %s: %v", root, err)
			continue
		}
		var exists bool
		if err := pg.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=$1)", journal.TaskID).Scan(&exists); err != nil {
			return err
		}
		stage := &taskFileDeleteStage{stageDir: root, moves: journal.Moves}
		if exists {
			err = stage.rollback()
		} else {
			err = stage.commit()
		}
		if err != nil {
			log.Printf("[task-delete] 恢复暂存目录 %s: %v", root, err)
		}
	}
	return nil
}

func validTaskFileDeleteJournal(dataDir, root string, journal taskFileDeleteJournal) bool {
	id := strconv.FormatInt(journal.TaskID, 10)
	if journal.Version != 1 || journal.TaskID <= 0 || !strings.HasPrefix(filepath.Base(root), "task-"+id+"-") {
		return false
	}
	for _, move := range journal.Moves {
		staged, err := filepath.Rel(root, move.Staged)
		if err != nil || !filepath.IsLocal(staged) || staged == "." || filepath.Dir(staged) != "." {
			return false
		}
		sourcePath := filepath.Clean(move.Source)
		if filepath.Dir(sourcePath) == filepath.Join(dataDir, "noa") && isTaskNOADir(filepath.Base(sourcePath), journal.ExplorationID) {
			continue
		}
		if sourcePath != filepath.Join(dataDir, "tasks", id) {
			source, err := filepath.Rel(filepath.Join(dataDir, "transcripts"), move.Source)
			if err != nil || !filepath.IsLocal(source) || source == "." {
				return false
			}
		}
	}
	return true
}
