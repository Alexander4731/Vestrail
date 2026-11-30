package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/traffic"
)

var archiveStreamTables = []string{"llm_records", "exploration_nodes", "activity", "side_question_requests"}

func (s *Server) snapshotArchiveWithStreams(taskID int64, root string, version int) (*db.TaskArchiveSnapshot, error) {
	v6 := version == db.TaskArchiveStreamingVersion
	tables := archiveStreamTables[:1]
	if v6 {
		tables = archiveStreamTables
	}
	files := make(map[string]*os.File, len(tables))
	writers := make(map[string]io.Writer, len(tables))
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	for _, table := range tables {
		path := filepath.Join(root, filepath.FromSlash(db.TaskArchiveStreamPath(version, table)))
		if err := os.MkdirAll(filepath.Dir(path), archiveDirMode); err != nil {
			return nil, err
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, archiveFileMode)
		if err != nil {
			return nil, err
		}
		files[table], writers[table] = file, file
	}
	var snapshot *db.TaskArchiveSnapshot
	var err error
	if v6 {
		snapshot, err = s.m.pg.SnapshotTaskArchiveV6(s.ctx, taskID, writers)
	} else {
		snapshot, err = s.m.pg.SnapshotTaskArchiveWithLLMRecordsContext(s.ctx, taskID, writers["llm_records"])
	}
	if err != nil {
		return nil, err
	}
	snapshot.StreamDigests = map[string]db.ArchiveStreamDigest{}
	for table, file := range files {
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return nil, err
		}
		delete(files, table)
		if v6 {
			digest, err := taskArchiveStreamDigest(s.ctx, file.Name())
			if err != nil {
				return nil, err
			}
			snapshot.StreamDigests[table] = digest
			if table == "exploration_nodes" {
				graph, err := os.Open(file.Name())
				if err != nil {
					return nil, err
				}
				if err := errors.Join(snapshot.ReadArchiveStreamGoals(archiveContextReader{s.ctx, graph}), graph.Close()); err != nil {
					return nil, err
				}
			}
		}
	}
	return snapshot, nil
}

func taskArchiveStreamDigest(ctx context.Context, path string) (db.ArchiveStreamDigest, error) {
	file, err := os.Open(path)
	if err != nil {
		return db.ArchiveStreamDigest{}, err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, archiveContextReader{ctx, file})
	return db.ArchiveStreamDigest{Bytes: size, SHA256: hex.EncodeToString(hash.Sum(nil))}, err
}

func openTaskArchiveStreams(ctx context.Context, snapshot *db.TaskArchiveSnapshot, root string) (map[string]io.Reader, func(), error) {
	var files []*os.File
	closeFiles := func() {
		for _, file := range files {
			_ = file.Close()
		}
		files = nil
	}
	verify := func(key, path string) error {
		want, ok := snapshot.StreamDigests[key]
		if !ok {
			return fmt.Errorf("archive stream %s has no checksum", key)
		}
		got, err := taskArchiveStreamDigest(ctx, path)
		if err == nil && got != want {
			err = fmt.Errorf("archive stream %s checksum or size mismatch", key)
		}
		return err
	}
	v6 := snapshot.FormatVersion == db.TaskArchiveStreamingVersion
	if v6 {
		if len(snapshot.StreamedTables) != len(archiveStreamTables) {
			return nil, closeFiles, db.ErrTaskArchiveFormatMismatch
		}
		path := filepath.Join(root, "traffic", traffic.ArchiveStreamName)
		if _, listed := snapshot.StreamDigests["traffic"]; listed {
			if err := verify("traffic", path); err != nil {
				return nil, closeFiles, err
			}
		} else if _, err := os.Stat(path); !os.IsNotExist(err) || snapshot.DataCounts["traffic"] > 0 {
			return nil, closeFiles, db.ErrTaskArchiveFormatMismatch
		}
	}
	streams := map[string]io.Reader{}
	for table, relative := range snapshot.StreamedTables {
		if relative == "" || relative != db.TaskArchiveStreamPath(snapshot.FormatVersion, table) {
			closeFiles()
			return nil, closeFiles, db.ErrTaskArchiveFormatMismatch
		}
		path := filepath.Join(root, filepath.FromSlash(relative))
		if v6 {
			if err := verify(table, path); err != nil {
				closeFiles()
				return nil, closeFiles, err
			}
		}
		file, err := os.Open(path)
		if err != nil {
			closeFiles()
			return nil, closeFiles, err
		}
		files = append(files, file)
		if table == "exploration_nodes" {
			if err := snapshot.ReadArchiveStreamGoals(archiveContextReader{ctx, file}); err != nil {
				closeFiles()
				return nil, closeFiles, err
			}
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				closeFiles()
				return nil, closeFiles, err
			}
		}
		streams[table] = archiveContextReader{ctx, file}
	}
	return streams, closeFiles, nil
}
