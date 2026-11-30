package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	pgdb "github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/intercept"
	"github.com/Alexander4731/Vestrail/internal/env"
	"github.com/Alexander4731/Vestrail/traffic"
)

const taskArchivePollInterval = 2 * time.Second

// ErrTrafficStoreUnavailable indicates that an archive needs the local traffic store.
var ErrTrafficStoreUnavailable = errors.New("流量存储不可用")

type archiveBatchRequest struct {
	TaskIDs    []string `json:"task_ids"`
	ArchiveIDs []int64  `json:"archive_ids"`
}

type archiveBatchItem struct {
	ID      string `json:"id"`
	OK      bool   `json:"ok"`
	Queued  bool   `json:"queued"`
	Error   string `json:"error,omitempty"`
	Archive int64  `json:"archive_id,omitempty"`
}

func (s *Server) startTaskArchiveWorker() {
	if s.m == nil || s.m.pg == nil {
		return
	}
	recoveryFailed := false
	if err := s.m.pg.RecoverTaskArchiveJobs(); err != nil {
		log.Printf("[task-archive] recover jobs: %v", err)
		recoveryFailed = true
	}
	if err := recoverTaskArchiveStages(s.m.dir, s.m.pg); err != nil {
		log.Printf("[task-archive] recover file staging: %v", err)
		recoveryFailed = s.isolateArchiveRecovery(err) || recoveryFailed
	}
	if err := recoverTaskArchiveRestoreStages(s.m.dir, s.m.pg, s.m.traffic); err != nil {
		log.Printf("[task-archive] recover restore staging: %v", err)
		recoveryFailed = s.isolateArchiveRecovery(err) || recoveryFailed
	}
	if err := recoverTaskArchiveDeletePackages(s.m.dir, s.m.pg); err != nil {
		log.Printf("[task-archive] recover delete packages: %v", err)
		recoveryFailed = s.isolateArchiveRecovery(err) || recoveryFailed
	}
	if recoveryFailed {
		s.archiveRecoveryFailed = true
		log.Printf("[task-archive] worker disabled because startup recovery is incomplete")
		return
	}
	s.archiveReady = true
	s.archiveWG.Add(1)
	go func() {
		defer s.archiveWG.Done()
		ticker := time.NewTicker(taskArchivePollInterval)
		defer ticker.Stop()
		for {
			if err := runMaintenance("task archive queue", s.runOneTaskArchiveJob); err != nil {
				log.Printf("[task-archive] worker: %v", err)
			}
			select {
			case <-s.ctx.Done():
				return
			case <-s.archiveWake:
			case <-ticker.C:
			}
		}
	}()
	s.notifyTaskArchiveWorker()
}

// isolateArchiveRecovery returns true for an error that prevents queue startup.
func (s *Server) isolateArchiveRecovery(err error) bool {
	if group, ok := err.(interface{ Unwrap() []error }); ok {
		fatal := false
		for _, item := range group.Unwrap() {
			fatal = s.isolateArchiveRecovery(item) || fatal
		}
		return fatal
	}
	var issue *archiveRecoveryProblem
	if !errors.As(err, &issue) {
		return true
	}
	archive, err := s.m.pg.GetTaskArchive(issue.archiveID)
	if err != nil {
		log.Printf("[task-archive] resolve isolated archive %d: %v", issue.archiveID, err)
		return true
	}
	if err := s.m.pg.QuarantineTaskArchive(issue.archiveID, issue.Error()); err != nil {
		log.Printf("[task-archive] isolate archive %d: %v", issue.archiveID, err)
		return true
	}
	if s.archiveIsolated == nil {
		s.archiveIsolated = make(map[int64]bool)
		s.archiveIsolatedTasks = make(map[int64]bool)
	}
	s.archiveIsolated[issue.archiveID] = true
	if archive != nil {
		s.archiveIsolatedTasks[archive.TaskID] = true
	}
	return false
}

func (s *Server) notifyTaskArchiveWorker() {
	if s == nil || s.archiveWake == nil {
		return
	}
	select {
	case s.archiveWake <- struct{}{}:
	default:
	}
}

func (s *Server) runOneTaskArchiveJob() error {
	s.archiveMutationMu.RLock()
	defer s.archiveMutationMu.RUnlock()
	if s.rollbackPending {
		return nil
	}
	job, err := s.m.pg.ClaimTaskArchiveJob(s.ctx)
	if err != nil || job == nil {
		return err
	}
	runErr := runMaintenance(fmt.Sprintf("archive job %d", job.ID), func() error {
		switch job.State {
		case pgdb.Archiving:
			return s.archiveTask(job)
		case pgdb.Restoring:
			return s.restoreTaskArchive(job)
		case pgdb.Deleting:
			return s.deleteTaskArchive(job)
		default:
			return fmt.Errorf("unknown claimed archive state %q", job.State)
		}
	})
	if runErr != nil {
		var incomplete *incompleteArchiveRollback
		if s.ctx.Err() != nil && errors.Is(runErr, s.ctx.Err()) && !errors.As(runErr, &incomplete) {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 3*time.Second)
			defer cancel()
			return s.m.pg.RequeueInterruptedTaskArchiveJob(ctx, job.ID, job.State)
		}
		if failErr := s.m.pg.FailTaskArchiveJob(job.ID, job.State, runErr); failErr != nil {
			return errors.Join(runErr, failErr)
		}
		return fmt.Errorf("archive job %d (%s): %w", job.ID, job.State, runErr)
	}
	// Drain another queued item without waiting for the periodic poll.
	s.notifyTaskArchiveWorker()
	return nil
}

type incompleteArchiveRollback struct{ err error }

func (e *incompleteArchiveRollback) Error() string { return e.err.Error() }
func (e *incompleteArchiveRollback) Unwrap() error { return e.err }

func joinArchiveRollback(cause, rollbackErr error) error {
	if rollbackErr != nil {
		return errors.Join(cause, &incompleteArchiveRollback{rollbackErr})
	}
	return cause
}

func (s *Server) archiveTask(job *pgdb.TaskArchive) (runErr error) {
	taskID := strconv.FormatInt(job.TaskID, 10)
	if !s.beginTaskDelete(taskID) {
		return errors.New("任务正在进行其他归档或删除操作")
	}
	committed := false
	defer func() {
		if !committed {
			s.abortTaskDelete(taskID)
		}
	}()
	s.cancelTaskChat(taskID, agent.AbortTaskDeleted)
	drainCtx, cancel := context.WithTimeout(s.ctx, taskDeleteDrainTimeout)
	defer cancel()
	if err := s.waitTaskQuiescent(drainCtx, taskID); err != nil {
		if shutdownErr := s.ctx.Err(); shutdownErr != nil {
			return shutdownErr
		}
		return errors.New("任务仍有运行中的 Agent，请先暂停后重试归档")
	}
	if err := s.drainTaskSideQuestions(drainCtx, taskID); err != nil {
		return err
	}
	task, err := s.m.pg.GetTask(job.TaskID)
	if err != nil {
		return err
	}
	if task == nil {
		return pgdb.ErrTaskArchiveNotFound
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "stage_files", 10)
	if err := intercept.ReplayExecutionReceipts(s.ctx, s.m.pg, filepath.Join(s.m.dir, "transcripts"), taskID); err != nil {
		return err
	}
	executionIDs, err := s.m.pg.ArchiveExecutionIDs(job.TaskID)
	if err != nil {
		return err
	}
	fileStage, err := stageTaskArchiveFiles(s.m.dir, job.ID, taskID, task.ExplorationID, executionIDs...)
	if err != nil {
		return err
	}
	defer func() {
		if !committed {
			runErr = joinArchiveRollback(runErr, fileStage.rollback())
		}
	}()
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "snapshot_database", 20)
	version := pgdb.TaskArchiveFormatVersion
	if env.Get("VESTRAIL_ARCHIVE_V6") == "1" {
		version = pgdb.TaskArchiveStreamingVersion
	}
	snapshot, err := s.snapshotArchiveWithStreams(job.TaskID, fileStage.payload, version)
	if err != nil {
		return err
	}
	snapshot.MinimumAppVersion = BuildVersion
	if snapshot.ExplorationID != task.ExplorationID {
		return errors.New("任务探索记录在归档快照期间发生变化")
	}
	if (s.m.traffic == nil || s.m.trafficRecoveryFailed) && len(snapshot.Hosts) > 0 {
		if _, err := os.Stat(filepath.Join(s.m.dir, "traffic", "_index", "index.sqlite")); err == nil {
			return fmt.Errorf("无法归档已有热流量：%w", ErrTrafficStoreUnavailable)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("检查热流量存储：%w", err)
		}
	}
	var exported map[string][]string
	if s.m.traffic != nil && !s.m.trafficRecoveryFailed && len(snapshot.Hosts) > 0 {
		_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "snapshot_traffic", 38)
		trafficDir := filepath.Join(fileStage.payload, "traffic")
		trafficCount, byHost, err := s.m.traffic.ExportArchiveHosts(snapshot.Hosts, trafficDir, version == pgdb.TaskArchiveStreamingVersion)
		if err != nil {
			return err
		}
		snapshot.DataCounts["traffic"] = trafficCount
		if version == pgdb.TaskArchiveStreamingVersion {
			digest, err := taskArchiveStreamDigest(s.ctx, filepath.Join(trafficDir, traffic.ArchiveStreamName))
			if err != nil {
				return err
			}
			snapshot.StreamDigests["traffic"] = digest
		}
		exported = byHost
	}
	archivePath := taskArchivePath(s.m.dir, job.ID, taskID)
	evidenceSnapshots, err := pgdb.ArchiveEvidenceSnapshots(snapshot)
	if err != nil {
		return err
	}
	if err = s.evidenceStore().CopySnapshots(s.ctx, evidenceSnapshots, filepath.Join(fileStage.payload, "evidence")); err != nil {
		return err
	}
	if err := archiveExecutionFiles(fileStage.payload, snapshot, false); err != nil {
		return err
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "compress", 50)
	originalSize, compressedSize, checksum, err := writeTaskArchivePackageContext(s.ctx, archivePath, fileStage.payload, snapshot)
	if err != nil {
		return err
	}
	removePackage := true
	defer func() {
		if removePackage {
			_ = os.Remove(archivePath)
		}
	}()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "compact_database", 78)
	var trafficStage *traffic.HostDeleteStage
	var prepareTraffic func([]string) error
	if len(exported) != 0 {
		prepareTraffic = func(exclusive []string) error {
			var ids []string
			for _, host := range exclusive {
				ids = append(ids, exported[host]...)
			}
			var err error
			trafficStage, err = s.m.traffic.StageDeleteExchangeIDsForArchive(ids, job.ID, job.TaskID)
			return err
		}
	}
	if err := s.m.pg.CompleteTaskArchivePrepared(s.ctx, job.ID, snapshot, archivePath, checksum, originalSize, compressedSize, prepareTraffic); err != nil {
		if rollbackErr := trafficStage.Rollback(); rollbackErr != nil {
			return errors.Join(err, &incompleteArchiveRollback{rollbackErr})
		}
		return err
	}
	committed = true
	removePackage = false
	if err := trafficStage.Commit(); err != nil {
		log.Printf("[task-archive] archive %d committed; exact traffic cleanup: %v", job.ID, err)
	}
	if err := fileStage.commit(); err != nil {
		warning := "归档已完成，但暂存目录清理失败：" + err.Error()
		log.Printf("[task-archive] task %s: %s", taskID, warning)
		_ = s.m.pg.AppendTaskArchiveWarning(job.ID, warning)
	}
	s.m.forgetTask(taskID, job.TaskID)
	s.engine.StopTask(taskID)
	s.taskAgentMu.Lock()
	delete(s.taskAgents, taskID)
	s.taskAgentMu.Unlock()
	go s.reconcileConcurrency()
	return nil
}

func (s *Server) restoreTaskArchive(job *pgdb.TaskArchive) (runErr error) {
	if err := validateArchivePath(s.m.dir, job.ArchivePath); err != nil {
		return err
	}
	// A prior attempt may have committed PostgreSQL and files, then failed only
	// while consuming the package. Finish that cleanup without replaying rows.
	if restored, err := s.m.pg.IsTaskArchiveRestored(job.ID); err != nil {
		return err
	} else if restored {
		return s.finishTaskArchiveRestore(job)
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "verify_package", 10)
	restoreParent := filepath.Join(taskArchiveRoot(s.m.dir), ".restore")
	if err := os.MkdirAll(restoreParent, archiveDirMode); err != nil {
		return err
	}
	if job.OriginalSize > 0 {
		available, err := archiveDiskAvailable(restoreParent)
		if err != nil {
			return fmt.Errorf("check task archive restore space: %w", err)
		}
		if uint64(job.OriginalSize) > available {
			return fmt.Errorf("insufficient task archive restore space: need %d bytes, available %d", job.OriginalSize, available)
		}
	}
	extracted, err := os.MkdirTemp(restoreParent, fmt.Sprintf("%d-", job.ID))
	if err != nil {
		return err
	}
	defer func() {
		var incomplete *incompleteArchiveRollback
		if !errors.As(runErr, &incomplete) {
			_ = os.RemoveAll(extracted)
		}
	}()
	if err := extractTaskArchivePackageContext(s.ctx, job.ArchivePath, job.SHA256, extracted); err != nil {
		return err
	}
	manifestRaw, err := os.ReadFile(filepath.Join(extracted, "manifest.json"))
	if err != nil {
		return err
	}
	var snapshot pgdb.TaskArchiveSnapshot
	if err := json.Unmarshal(manifestRaw, &snapshot); err != nil {
		return err
	}
	if snapshot.TaskID != job.TaskID || !pgdb.IsTaskArchiveFormatSupported(snapshot.FormatVersion) {
		return pgdb.ErrTaskArchiveFormatMismatch
	}
	if s.m.traffic == nil || s.m.trafficRecoveryFailed {
		if snapshot.DataCounts["traffic"] > 0 {
			return fmt.Errorf("归档包含流量：%w", ErrTrafficStoreUnavailable)
		}
		hasTraffic, err := traffic.ArchiveHasTraffic(filepath.Join(extracted, "traffic"))
		if err != nil {
			return err
		}
		if hasTraffic {
			return fmt.Errorf("归档包含流量：%w", ErrTrafficStoreUnavailable)
		}
	}
	evidenceSnapshots, err := pgdb.ArchiveEvidenceSnapshots(&snapshot)
	if err != nil {
		return err
	}
	databaseRestored := false
	err = s.evidenceStore().WithInstalledSnapshots(s.ctx, evidenceSnapshots, filepath.Join(extracted, "evidence"), func() error {
		err := s.restoreTaskArchivePayload(job, &snapshot, extracted)
		databaseRestored = err == nil
		return err
	})
	if !databaseRestored {
		return err
	}
	if err != nil {
		log.Printf("[task-archive] restore %d committed; evidence lock cleanup: %v", job.ID, err)
	}
	return s.finishTaskArchiveRestore(job)
}

func (s *Server) restoreTaskArchivePayload(job *pgdb.TaskArchive, snapshot *pgdb.TaskArchiveSnapshot, extracted string) (runErr error) {
	var err error
	if err := pgdb.ValidateArchiveExecutions(snapshot); err != nil {
		return err
	}
	if snapshot.FormatVersion >= 4 {
		if err := archiveExecutionFiles(extracted, snapshot, true); err != nil {
			return err
		}
	} else if _, err := os.Lstat(filepath.Join(extracted, "executions")); !os.IsNotExist(err) {
		return fmt.Errorf("旧格式归档不能携带未经身份验证的执行文件")
	}
	streams, closeStreams, err := openTaskArchiveStreams(s.ctx, snapshot, extracted)
	if err != nil {
		return err
	}
	defer closeStreams()
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "restore_files", 35)
	files, err := installTaskArchiveFiles(s.m.dir, extracted, strconv.FormatInt(job.TaskID, 10), job.ID, snapshot.ExplorationID)
	if err != nil {
		return err
	}
	databaseRestored := false
	trafficJournal := filepath.Join(extracted, trafficRestoreJournalName)
	defer func() {
		if !databaseRestored {
			if err := errors.Join(s.m.traffic.RollbackArchiveImport(trafficJournal), files.rollback()); err != nil {
				runErr = errors.Join(runErr, &incompleteArchiveRollback{err})
			}
		}
	}()
	if s.m.traffic != nil && !s.m.trafficRecoveryFailed {
		_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "restore_traffic", 55)
		if err := s.m.traffic.RestoreArchiveTraffic(filepath.Join(extracted, "traffic"), trafficJournal, snapshot.DataCounts["traffic"], snapshot.FormatVersion == pgdb.TaskArchiveStreamingVersion); err != nil {
			return err
		}
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "restore_database", 70)
	warnings, err := s.m.pg.RestoreTaskArchiveStreams(s.ctx, job.ID, snapshot, job.RemainingTimeoutSeconds, streams)
	if err != nil {
		return err
	}
	databaseRestored = true
	closeStreams()
	for _, warning := range warnings {
		log.Printf("[task-archive] restored task %d with warning: %s", job.TaskID, warning)
	}
	if len(warnings) > 0 {
		if _, err := s.m.pg.Exploration(snapshot.ExplorationID).AppendActivity(pgdb.Activity{
			Worker: "system", Kind: "system", Summary: "任务还原完成，但部分关联已降级", Detail: strings.Join(warnings, "\n"),
		}); err != nil {
			log.Printf("[task-archive] persist restore warnings for task %d: %v", job.TaskID, err)
		}
	}
	return nil
}

func (s *Server) finishTaskArchiveRestore(job *pgdb.TaskArchive) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 5*time.Second)
	defer cancel()
	if err := os.Remove(job.ArchivePath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := s.m.pg.CompleteTaskArchiveRestoreContext(ctx, job.ID); err != nil {
		return err
	}
	if s.ctx.Err() == nil {
		s.loadRestoredTask(job.TaskID)
	}
	return nil
}

func (s *Server) loadRestoredTask(taskID int64) {
	id := strconv.FormatInt(taskID, 10)
	var restored *Task
	for _, task := range s.m.LoadExisting() {
		if task.ID == id {
			restored = task
			break
		}
	}
	if restored == nil {
		if task, ok := s.m.Task(id); ok {
			restored = task
		}
	}
	if restored == nil {
		return
	}
	lifecycle := restored.lifecycleSnapshot()
	if lifecycle.Paused {
		s.engine.Pause(id, agent.AbortPausedOnReload)
	}
	if !isTerminalStatus(lifecycle.Status) {
		s.engine.startDeadlineCoordinator(s.ctx, restored)
	}
}

func (s *Server) deleteTaskArchive(job *pgdb.TaskArchive) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if err := validateArchivePath(s.m.dir, job.ArchivePath); err != nil {
		return err
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "stage_package_delete", 35)
	staged, moved, err := stageTaskArchivePackageDelete(job.ArchivePath, job.ID)
	if err != nil {
		return err
	}
	_ = s.m.pg.UpdateTaskArchiveProgress(job.ID, "delete_metadata", 70)
	if err := s.m.pg.DeleteTaskArchiveStub(job.ID); err != nil {
		if moved {
			_ = os.Rename(staged, job.ArchivePath)
		}
		return err
	}
	if moved {
		if err := os.Remove(staged); err != nil && !os.IsNotExist(err) {
			log.Printf("[task-archive] archived task %d metadata deleted; stale package cleanup failed: %v", job.TaskID, err)
		}
	}
	return nil
}

func (s *Server) rejectArchiveUnavailable(w http.ResponseWriter) bool {
	if !s.archiveRecoveryFailed {
		return false
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{
		"error": "归档队列暂不可用",
		"code":  "archive_worker_unavailable",
	})
	return true
}

func validateArchivePath(dataDir, candidate string) error {
	if strings.TrimSpace(candidate) == "" {
		return errors.New("归档包路径为空")
	}
	root, err := filepath.Abs(taskArchiveRoot(dataDir))
	if err != nil {
		return err
	}
	path, err := filepath.Abs(candidate)
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(root, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return errors.New("归档包路径不在受管目录内")
	}
	return nil
}

func (s *Server) listTaskArchives(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("size"))
	result, err := s.m.pg.ListTaskArchives(r.URL.Query().Get("q"), r.URL.Query().Get("state"), page, size)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, result)
}

func (s *Server) getTaskArchive(w http.ResponseWriter, r *http.Request) {
	id, ok := pathInt(r, "id")
	if !ok {
		writeErr(w, 400, "归档 id 无效")
		return
	}
	item, err := s.m.pg.GetTaskArchive(id)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if item == nil {
		writeErr(w, 404, "归档不存在")
		return
	}
	writeJSON(w, 200, item)
}

func (s *Server) queueTaskArchive(w http.ResponseWriter, r *http.Request) {
	if s.rejectArchiveUnavailable(w) {
		return
	}
	id, ok := canonicalTaskID(r.PathValue("id"))
	if !ok {
		writeErr(w, 400, "任务 id 无效")
		return
	}
	numeric, _ := strconv.ParseInt(id, 10, 64)
	if s.archiveIsolatedTasks[numeric] {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "归档暂存需要处理", "code": "archive_recovery_isolated"})
		return
	}
	item, err := s.m.pg.QueueTaskArchive(numeric)
	if err != nil {
		writeArchiveError(w, err)
		return
	}
	s.notifyTaskArchiveWorker()
	writeJSON(w, http.StatusAccepted, item)
}

func (s *Server) queueTaskArchiveRestore(w http.ResponseWriter, r *http.Request) {
	if s.rejectArchiveUnavailable(w) {
		return
	}
	id, ok := pathInt(r, "id")
	if !ok {
		writeErr(w, 400, "归档 id 无效")
		return
	}
	if s.archiveIsolated[id] {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "归档暂存需要处理", "code": "archive_recovery_isolated"})
		return
	}
	item, err := s.m.pg.QueueTaskArchiveRestore(id)
	if err != nil {
		writeArchiveError(w, err)
		return
	}
	s.notifyTaskArchiveWorker()
	writeJSON(w, http.StatusAccepted, item)
}

func (s *Server) queueTaskArchiveDelete(w http.ResponseWriter, r *http.Request) {
	if s.rejectArchiveUnavailable(w) {
		return
	}
	id, ok := pathInt(r, "id")
	if !ok {
		writeErr(w, 400, "归档 id 无效")
		return
	}
	if s.archiveIsolated[id] {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "归档暂存需要处理", "code": "archive_recovery_isolated"})
		return
	}
	item, err := s.m.pg.QueueTaskArchiveDelete(id)
	if err != nil {
		writeArchiveError(w, err)
		return
	}
	s.notifyTaskArchiveWorker()
	writeJSON(w, http.StatusAccepted, item)
}

func (s *Server) queueTaskArchivesBatch(w http.ResponseWriter, r *http.Request) {
	if s.rejectArchiveUnavailable(w) {
		return
	}
	var request archiveBatchRequest
	if err := decode(w, r, &request); err != nil {
		writeBodyDecodeError(w, err, err.Error())
		return
	}
	parsed := normalizeBatchTaskIDs(request.TaskIDs)
	if len(parsed) == 0 {
		writeErr(w, 400, "task_ids 不能为空")
		return
	}
	if len(parsed) > 100 {
		writeErr(w, 400, "一次最多处理 100 个任务")
		return
	}
	ids := make([]string, 0, len(parsed))
	items := make([]archiveBatchItem, 0, len(parsed))
	for _, item := range parsed {
		if !item.valid {
			items = append(items, archiveBatchItem{ID: item.id, Error: "任务 id 无效"})
			continue
		}
		ids = append(ids, item.id)
	}
	ids = s.orderLiveTaskArchiveBatch(ids)
	for _, id := range ids {
		numeric, _ := strconv.ParseInt(id, 10, 64)
		if s.archiveIsolatedTasks[numeric] {
			items = append(items, archiveBatchItem{ID: id, Error: "归档暂存需要处理"})
			continue
		}
		archive, err := s.m.pg.QueueTaskArchive(numeric)
		item := archiveBatchItem{ID: id, OK: err == nil, Queued: err == nil}
		if err != nil {
			item.Error = err.Error()
		} else {
			item.Archive = archive.ID
		}
		items = append(items, item)
	}
	s.notifyTaskArchiveWorker()
	writeJSON(w, http.StatusAccepted, map[string]any{"items": items})
}

func (s *Server) queueTaskArchiveActionBatch(w http.ResponseWriter, r *http.Request, action string) {
	if s.rejectArchiveUnavailable(w) {
		return
	}
	var request archiveBatchRequest
	if err := decode(w, r, &request); err != nil {
		writeBodyDecodeError(w, err, err.Error())
		return
	}
	ids, err := normalizeArchiveIDs(request.ArchiveIDs)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	ids = s.orderColdTaskArchiveBatch(ids, action == "restore")
	items := make([]archiveBatchItem, 0, len(ids))
	for _, id := range ids {
		if s.archiveIsolated[id] {
			items = append(items, archiveBatchItem{ID: strconv.FormatInt(id, 10), Archive: id, Error: "归档暂存需要处理"})
			continue
		}
		var archive *pgdb.TaskArchive
		if action == "restore" {
			archive, err = s.m.pg.QueueTaskArchiveRestore(id)
		} else {
			archive, err = s.m.pg.QueueTaskArchiveDelete(id)
		}
		item := archiveBatchItem{ID: strconv.FormatInt(id, 10), Archive: id, OK: err == nil, Queued: err == nil}
		if err != nil {
			item.Error = err.Error()
		} else if archive != nil {
			item.Archive = archive.ID
		}
		items = append(items, item)
	}
	s.notifyTaskArchiveWorker()
	writeJSON(w, http.StatusAccepted, map[string]any{"items": items})
}

func (s *Server) restoreTaskArchivesBatch(w http.ResponseWriter, r *http.Request) {
	s.queueTaskArchiveActionBatch(w, r, "restore")
}

func (s *Server) deleteTaskArchivesBatch(w http.ResponseWriter, r *http.Request) {
	s.queueTaskArchiveActionBatch(w, r, "delete")
}

func normalizeArchiveIDs(ids []int64) ([]int64, error) {
	if len(ids) == 0 {
		return nil, errors.New("archive_ids 不能为空")
	}
	if len(ids) > 100 {
		return nil, errors.New("一次最多处理 100 个归档")
	}
	seen := map[int64]bool{}
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, fmt.Errorf("归档 id %d 无效", id)
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, nil
}

func (s *Server) orderLiveTaskArchiveBatch(ids []string) []string {
	sources := map[string][]string{}
	for _, id := range ids {
		if task, ok := s.m.Task(id); ok {
			for _, sourceID := range task.lifecycleSnapshot().SourceTaskIDs {
				sources[id] = append(sources[id], strconv.FormatInt(sourceID, 10))
			}
		}
	}
	return topoTaskIDs(ids, sources, false)
}

func (s *Server) orderColdTaskArchiveBatch(ids []int64, restore bool) []int64 {
	taskToArchive := map[string]int64{}
	sources := map[string][]string{}
	var taskIDs []string
	for _, id := range ids {
		archive, err := s.m.pg.GetTaskArchive(id)
		if err != nil || archive == nil {
			continue
		}
		taskID := strconv.FormatInt(archive.TaskID, 10)
		taskToArchive[taskID] = id
		taskIDs = append(taskIDs, taskID)
		for _, sourceID := range archive.SourceTaskIDs {
			sources[taskID] = append(sources[taskID], strconv.FormatInt(sourceID, 10))
		}
	}
	orderedTasks := topoTaskIDs(taskIDs, sources, restore)
	ordered := make([]int64, 0, len(ids))
	seen := map[int64]bool{}
	for _, taskID := range orderedTasks {
		id := taskToArchive[taskID]
		ordered = append(ordered, id)
		seen[id] = true
	}
	for _, id := range ids {
		if !seen[id] {
			ordered = append(ordered, id)
		}
	}
	return ordered
}

// topoTaskIDs orders source->dependent for restore and dependent->source for
// archive/delete. Cycles are impossible at creation, but stable fallback keeps a
// damaged database operable.
func topoTaskIDs(ids []string, sources map[string][]string, restore bool) []string {
	set := map[string]bool{}
	for _, id := range ids {
		set[id] = true
	}
	adjacency := map[string][]string{}
	indegree := map[string]int{}
	for id := range set {
		indegree[id] = 0
	}
	for dependent, sourceIDs := range sources {
		for _, source := range sourceIDs {
			if !set[dependent] || !set[source] {
				continue
			}
			from, to := dependent, source
			if restore {
				from, to = source, dependent
			}
			adjacency[from] = append(adjacency[from], to)
			indegree[to]++
		}
	}
	queue := []string{}
	for _, id := range ids {
		if indegree[id] == 0 {
			queue = append(queue, id)
		}
	}
	ordered := make([]string, 0, len(ids))
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		ordered = append(ordered, id)
		for _, next := range adjacency[id] {
			indegree[next]--
			if indegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(ordered) != len(ids) {
		seen := map[string]bool{}
		for _, id := range ordered {
			seen[id] = true
		}
		for _, id := range ids {
			if !seen[id] {
				ordered = append(ordered, id)
			}
		}
	}
	return ordered
}

func writeArchiveError(w http.ResponseWriter, err error) {
	status := http.StatusConflict
	if errors.Is(err, pgdb.ErrTaskArchiveNotFound) {
		status = http.StatusNotFound
	} else if !errors.Is(err, pgdb.ErrTaskArchiveIneligible) &&
		!errors.Is(err, pgdb.ErrTaskArchiveQueued) &&
		!errors.Is(err, pgdb.ErrTaskArchiveDependent) &&
		!errors.Is(err, pgdb.ErrTaskArchiveState) &&
		!errors.Is(err, pgdb.ErrTaskArchiveDeleteBlocked) {
		status = http.StatusInternalServerError
	}
	writeErr(w, status, err.Error())
}
