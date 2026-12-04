package traffic

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const ArchiveStreamName = "exchanges.ndjson"

// ArchiveSnapshot is the portable traffic subset embedded in one task archive.
// Large content-addressed bodies are copied alongside this manifest rather than
// base64-encoded, preserving deduplication and allowing the tar writer to stream.
type ArchiveSnapshot struct {
	Version   int               `json:"version"`
	Exchanges []ArchiveExchange `json:"exchanges"`
	Blobs     []string          `json:"blobs"`
}

type ArchiveExchange struct {
	ID          string `json:"id"`
	TS          int64  `json:"ts"`
	Host        string `json:"host"`
	Method      string `json:"method"`
	URLTemplate string `json:"url_template"`
	URL         string `json:"url"`
	Status      int    `json:"status"`
	ContentType string `json:"content_type"`
	ReqLen      int    `json:"req_len"`
	RespLen     int    `json:"resp_len"`
	ReqHead     string `json:"req_head"`
	ReqBody     []byte `json:"req_body,omitempty"`
	ReqBlob     string `json:"req_blob,omitempty"`
	RespHead    string `json:"resp_head"`
	RespBody    []byte `json:"resp_body,omitempty"`
	RespBlob    string `json:"resp_blob,omitempty"`
}

// ExportHosts writes an exact-host snapshot to dir. It holds the traffic writer
// lock while reading SQLite and blobs, so each body and its index row come from
// one consistent point in time.
func (t *Traffic) ExportHosts(hosts []string, dir string) (int64, error) {
	return t.exportHosts(hosts, dir, nil, false)
}

func (t *Traffic) ExportHostsWithIDs(hosts []string, dir string) (int64, map[string][]string, error) {
	return t.ExportArchiveHosts(hosts, dir, false)
}

func (t *Traffic) ExportArchiveHosts(hosts []string, dir string, streamed bool) (int64, map[string][]string, error) {
	exported := make(map[string][]string)
	count, err := t.exportHosts(hosts, dir, exported, streamed)
	return count, exported, err
}

func (t *Traffic) exportHosts(hosts []string, dir string, exported map[string][]string, streamed bool) (int64, error) {
	if t == nil || len(hosts) == 0 {
		return 0, nil
	}
	if err := os.MkdirAll(filepath.Join(dir, "blobs"), 0o700); err != nil {
		return 0, err
	}
	t.wmu.Lock()
	defer t.wmu.Unlock()
	unique := uniqueArchiveHosts(hosts)
	placeholders := make([]string, len(unique))
	args := make([]any, len(unique))
	for i, host := range unique {
		placeholders[i] = "?"
		args[i] = host
	}
	ctx := context.Background()
	conn, err := t.db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, `SELECT id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path
FROM exchanges WHERE host IN (`+strings.Join(placeholders, ",")+`) ORDER BY ts,id`, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	bodyQuery, err := conn.PrepareContext(ctx, `SELECT req_head,req_body,req_blob,resp_head,resp_body,resp_blob
FROM exchange_bodies WHERE id=?`)
	if err != nil {
		return 0, err
	}
	defer bodyQuery.Close()
	snapshot := ArchiveSnapshot{Version: 1}
	var file *os.File
	var buffered *bufio.Writer
	var stream *json.Encoder
	if streamed {
		file, err = os.OpenFile(filepath.Join(dir, ArchiveStreamName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return 0, err
		}
		defer file.Close()
		buffered = bufio.NewWriterSize(file, 256<<10)
		stream = json.NewEncoder(buffered)
		snapshot.Version = 2
	}
	var count int64
	blobs := map[string]struct{}{}
	for rows.Next() {
		var item ArchiveExchange
		var legacyPath string
		if err := rows.Scan(&item.ID, &item.TS, &item.Host, &item.Method, &item.URLTemplate,
			&item.URL, &item.Status, &item.ContentType, &item.ReqLen, &item.RespLen, &legacyPath); err != nil {
			return 0, err
		}
		var reqBlob, respBlob sql.NullString
		err := bodyQuery.QueryRowContext(ctx, item.ID).Scan(&item.ReqHead, &item.ReqBody, &reqBlob, &item.RespHead, &item.RespBody, &respBlob)
		if errors.Is(err, sql.ErrNoRows) && strings.TrimSpace(legacyPath) != "" {
			req, readErr := os.ReadFile(filepath.Join(t.dir, legacyPath, "request.http"))
			if readErr != nil && !os.IsNotExist(readErr) {
				return 0, readErr
			}
			resp, readErr := os.ReadFile(filepath.Join(t.dir, legacyPath, "response.http"))
			if readErr != nil && !os.IsNotExist(readErr) {
				return 0, readErr
			}
			item.ReqHead, item.RespHead = string(req), string(resp)
		} else if err != nil {
			return 0, err
		}
		item.ReqBlob, item.RespBlob = reqBlob.String, respBlob.String
		for _, hash := range []string{item.ReqBlob, item.RespBlob} {
			if hash != "" {
				blobs[hash] = struct{}{}
			}
		}
		if stream == nil {
			snapshot.Exchanges = append(snapshot.Exchanges, item)
		} else if err := stream.Encode(item); err != nil {
			return 0, err
		}
		count++
		if exported != nil {
			exported[item.Host] = append(exported[item.Host], item.ID)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if file != nil {
		if err := buffered.Flush(); err != nil {
			return 0, err
		}
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return 0, err
		}
	}
	for hash := range blobs {
		source, err := t.blobPath(hash)
		if err != nil {
			return 0, err
		}
		if err := copyArchiveBlob(source, filepath.Join(dir, "blobs", hash+".bin"), "", 0o600); err != nil {
			return 0, err
		}
		snapshot.Blobs = append(snapshot.Blobs, hash)
	}
	sort.Strings(snapshot.Blobs)
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return 0, err
	}
	if err := os.WriteFile(filepath.Join(dir, "traffic.json"), raw, 0o600); err != nil {
		return 0, err
	}
	return count, nil
}

// ArchiveHasTraffic checks the extracted legacy traffic manifest before a
// restore can consume a package on an instance without a traffic store.
func ArchiveHasTraffic(dir string) (bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "traffic.json"))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var contents struct {
		Version   int        `json:"version"`
		Exchanges []struct{} `json:"exchanges"`
		Blobs     []string   `json:"blobs"`
	}
	if err := json.Unmarshal(raw, &contents); err != nil {
		return false, err
	}
	if contents.Version == 2 {
		info, err := os.Stat(filepath.Join(dir, ArchiveStreamName))
		if err != nil {
			return false, err
		}
		return info.Size() > 0 || len(contents.Blobs) > 0, nil
	}
	if contents.Version != 1 {
		return false, fmt.Errorf("unsupported traffic archive version %d", contents.Version)
	}
	return len(contents.Exchanges) > 0 || len(contents.Blobs) > 0, nil
}

// ImportArchive imports only missing exchange IDs. Current hot rows always win,
// and repeated restore attempts are safe after a partial external failure.
func (t *Traffic) ImportArchive(dir string) (int64, error) {
	return t.importArchive(dir, "", false, 0)
}

// ImportArchiveJournaled records which new IDs the SQLite transaction inserts
// before committing. Recovery can repeat deletion of those IDs after a crash.
func (t *Traffic) ImportArchiveJournaled(dir, journal string) (int64, error) {
	return t.importArchive(dir, journal, false, 0)
}

func (t *Traffic) RestoreArchiveTraffic(dir, journal string, expected int64, streamed bool) error {
	_, err := t.importArchive(dir, journal, streamed, expected)
	return err
}

type archiveImportJournal struct {
	Version int      `json:"version"`
	IDs     []string `json:"inserted_ids"`
}

func (t *Traffic) importArchive(dir, journal string, streamed bool, expected int64) (int64, error) {
	if t == nil {
		return 0, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, "traffic.json"))
	if os.IsNotExist(err) {
		if streamed && expected != 0 {
			return 0, errors.New("missing traffic stream metadata")
		}
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var snapshot ArchiveSnapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return 0, err
	}
	if (!streamed && snapshot.Version != 1) || (streamed && (snapshot.Version != 2 || len(snapshot.Exchanges) != 0)) {
		return 0, fmt.Errorf("unsupported traffic archive version %d", snapshot.Version)
	}
	exchanges := archiveExchangeRows(dir, snapshot)
	t.wmu.Lock()
	defer t.wmu.Unlock()
	validBlobs := make(map[string]bool, len(snapshot.Blobs))
	for _, hash := range snapshot.Blobs {
		if !blobHashRe.MatchString(hash) {
			return 0, fmt.Errorf("invalid archived traffic blob %q", hash)
		}
		destination := filepath.Join(t.dir, "_blobs", "sha256", hash[:2], hash+".bin")
		if err := copyArchiveBlob(filepath.Join(dir, "blobs", hash+".bin"), destination, hash, 0o644); err != nil {
			return 0, err
		}
		validBlobs[hash] = true
	}
	var indexed *json.Decoder
	var indexEncoder *json.Encoder
	if t.fts {
		temp, err := os.CreateTemp(dir, ".fts-*")
		if err != nil {
			return 0, err
		}
		defer func() {
			_ = temp.Close()
			_ = os.Remove(temp.Name())
		}()
		indexed = json.NewDecoder(temp)
		indexEncoder = json.NewEncoder(temp)
		if err := writeArchiveIndex(dir, exchanges, validBlobs, indexEncoder); err != nil {
			return 0, err
		}
		if _, err := temp.Seek(0, io.SeekStart); err != nil {
			return 0, err
		}
	}
	tx, err := t.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck
	var inserted []string
	var count int64
	for item, err := range exchanges {
		if err != nil {
			return 0, err
		}
		count++
		if !t.fts {
			if err := validateArchiveExchangeBlobs(item, validBlobs); err != nil {
				return 0, err
			}
		}
		var indexEntry string
		if indexed != nil {
			if err := indexed.Decode(&indexEntry); err != nil {
				return 0, err
			}
		}
		res, err := tx.Exec(`INSERT OR IGNORE INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path)
VALUES(?,?,?,?,?,?,?,?,?,?,'')`, item.ID, item.TS, item.Host, item.Method, item.URLTemplate,
			item.URL, item.Status, item.ContentType, item.ReqLen, item.RespLen)
		if err != nil {
			return 0, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		if n == 0 {
			continue
		}
		if _, err := tx.Exec(`INSERT INTO exchange_bodies(id,req_head,req_body,req_blob,resp_head,resp_body,resp_blob)
VALUES(?,?,?,?,?,?,?)`, item.ID, item.ReqHead, item.ReqBody, nullIfEmpty(item.ReqBlob),
			item.RespHead, item.RespBody, nullIfEmpty(item.RespBlob)); err != nil {
			return 0, err
		}
		for _, hash := range []string{item.ReqBlob, item.RespBlob} {
			if hash != "" {
				if _, err := tx.Exec(`INSERT OR IGNORE INTO blob_refs(hash,exchange_id) VALUES(?,?)`, hash, item.ID); err != nil {
					return 0, err
				}
			}
		}
		if t.fts {
			rowID, err := res.LastInsertId()
			if err != nil {
				return 0, err
			}
			if _, err := tx.Exec(`INSERT INTO ex_fts(rowid,content) VALUES(?,?)`, rowID, indexEntry); err != nil {
				return 0, err
			}
		}
		inserted = append(inserted, item.ID)
	}
	if streamed && expected != count {
		return 0, fmt.Errorf("traffic stream has %d rows, expected %d", count, expected)
	}
	if journal != "" && len(inserted) != 0 {
		if err := writeHostDeleteStageJournal(journal, archiveImportJournal{Version: 1, IDs: inserted}); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(inserted)), nil
}

// copyArchiveBlob keeps memory bounded independently of body size. Restore still
// verifies the source when a hot blob already exists; it never rewrites that blob.
// New files are published only after copying and checksum verification succeed.
// The caller holds wmu, matching the existing single-store publication contract.
func copyArchiveBlob(source, destination, expectedHash string, mode os.FileMode) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	digest := sha256.New()
	if expectedHash != "" {
		if _, err := os.Stat(destination); err == nil {
			if _, err := io.Copy(digest, input); err != nil {
				return err
			}
			if hex.EncodeToString(digest.Sum(nil)) != expectedHash {
				return fmt.Errorf("traffic blob checksum mismatch: %s", expectedHash)
			}
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		return err
	}
	output, err := os.CreateTemp(filepath.Dir(destination), ".archive-blob-*")
	if err != nil {
		return err
	}
	defer func() {
		output.Close()
		os.Remove(output.Name())
	}()
	if mode != 0o600 {
		if err := output.Chmod(mode); err != nil {
			return err
		}
	}
	var writer io.Writer = output
	if expectedHash != "" {
		writer = io.MultiWriter(output, digest)
	}
	_, copyErr := io.Copy(writer, input)
	if err := errors.Join(copyErr, output.Close()); err != nil {
		return err
	}
	if expectedHash != "" && hex.EncodeToString(digest.Sum(nil)) != expectedHash {
		return fmt.Errorf("traffic blob checksum mismatch: %s", expectedHash)
	}
	return os.Rename(output.Name(), destination)
}

func archiveExchangeRows(dir string, snapshot ArchiveSnapshot) iter.Seq2[ArchiveExchange, error] {
	return func(yield func(ArchiveExchange, error) bool) {
		if snapshot.Version == 1 {
			for _, item := range snapshot.Exchanges {
				if !yield(item, nil) {
					return
				}
			}
			return
		}
		file, err := os.Open(filepath.Join(dir, ArchiveStreamName))
		if err != nil {
			yield(ArchiveExchange{}, err)
			return
		}
		defer file.Close()
		decoder := json.NewDecoder(file)
		for {
			var item ArchiveExchange
			err := decoder.Decode(&item)
			if errors.Is(err, io.EOF) {
				return
			}
			if err == nil && (item.ID == "" || item.Host == "") {
				err = errors.New("traffic stream entry has no identity")
			}
			if !yield(item, err) || err != nil {
				return
			}
		}
	}
}

func validateArchiveExchangeBlobs(item ArchiveExchange, blobs map[string]bool) error {
	for _, hash := range []string{item.ReqBlob, item.RespBlob} {
		if hash != "" && !blobs[hash] {
			return fmt.Errorf("missing archived traffic blob %q", hash)
		}
	}
	return nil
}

func writeArchiveIndex(dir string, exchanges iter.Seq2[ArchiveExchange, error], blobs map[string]bool, out *json.Encoder) error {
	for item, err := range exchanges {
		if err != nil {
			return err
		}
		if err := validateArchiveExchangeBlobs(item, blobs); err != nil {
			return err
		}
		request, err := archiveBodyIndexText(dir, item.ReqBlob, item.ReqBody, archiveContentType(item.ReqHead))
		if err != nil {
			return err
		}
		response, err := archiveBodyIndexText(dir, item.RespBlob, item.RespBody, item.ContentType)
		if err != nil {
			return err
		}
		if err := out.Encode(strings.Join([]string{item.URL, item.ReqHead, request, item.RespHead, response}, "\n")); err != nil {
			return err
		}
	}
	return nil
}

func archiveContentType(head string) string {
	for line := range strings.SplitSeq(head, "\n") {
		if name, value, ok := strings.Cut(line, ":"); ok && strings.EqualFold(name, "Content-Type") {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func archiveBodyIndexText(dir, hash string, data []byte, contentType string) (string, error) {
	if hash != "" {
		file, err := os.Open(filepath.Join(dir, "blobs", hash+".bin"))
		if err != nil {
			return "", err
		}
		defer file.Close()
		data, err = io.ReadAll(io.LimitReader(file, maxIndexBody))
		if err != nil {
			return "", err
		}
	}
	if isBinaryBody(contentType, data) {
		return "", nil
	}
	return string(clipBytes(data, maxIndexBody)), nil
}

// RollbackArchiveImport removes only IDs recorded by the import transaction.
func (t *Traffic) RollbackArchiveImport(path string) error {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if t == nil {
		return errors.New("traffic store unavailable for archive rollback")
	}
	var journal archiveImportJournal
	if err := json.Unmarshal(raw, &journal); err != nil {
		return err
	}
	if journal.Version != 1 {
		return fmt.Errorf("unsupported traffic restore journal version %d", journal.Version)
	}
	t.wmu.Lock()
	defer t.wmu.Unlock()
	tx, err := t.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := t.deleteExchangeIDs(tx, journal.IDs); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if err := t.gcBlobs(); err != nil {
		return err
	}
	return os.Remove(path)
}

func (t *Traffic) deleteExchangeIDs(tx *sql.Tx, ids []string) (int64, error) {
	var deleted int64
	for offset := 0; offset < len(ids); offset += 500 {
		batch := ids[offset:min(offset+500, len(ids))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		count, err := t.deleteWhere(tx, "id IN (?"+strings.Repeat(",?", len(args)-1)+")", args...)
		if err != nil {
			return 0, err
		}
		deleted += count
	}
	return deleted, nil
}

// StageDeleteExchangeIDsForArchive limits deletion to confirmed package rows.
func (t *Traffic) StageDeleteExchangeIDsForArchive(ids []string, archiveID, taskID int64) (*HostDeleteStage, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if archiveID <= 0 || taskID <= 0 {
		return nil, errors.New("archive and task ids must be positive")
	}
	t.wmu.Lock()
	stage := &HostDeleteStage{traffic: t, exactArchive: true}
	fail := func(err error) (*HostDeleteStage, error) {
		return nil, errors.Join(err, stage.rollbackLocked())
	}
	parent := filepath.Join(t.dir, "_delete_staging")
	if err := os.MkdirAll(parent, 0700); err != nil {
		return fail(err)
	}
	var err error
	stage.stageDir, err = os.MkdirTemp(parent, "exchanges-")
	if err != nil {
		return fail(err)
	}
	journal := hostDeleteStageJournal{Version: 2, ArchiveID: archiveID, TaskID: taskID, ExchangeIDs: ids}
	if err := writeHostDeleteStageJournal(filepath.Join(stage.stageDir, hostDeleteStageJournalName), journal); err != nil {
		return fail(err)
	}
	stage.tx, err = t.db.Begin()
	if err != nil {
		return fail(err)
	}
	stage.deleted, err = t.deleteExchangeIDs(stage.tx, ids)
	if err != nil {
		return fail(err)
	}
	return stage, nil
}

func (t *Traffic) replayArchiveExchangeDelete(ids []string) error {
	tx, err := t.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := t.deleteExchangeIDs(tx, ids); err != nil {
		return err
	}
	return tx.Commit()
}

func uniqueArchiveHosts(hosts []string) []string {
	seen := make(map[string]struct{}, len(hosts))
	out := make([]string, 0, len(hosts))
	for _, host := range hosts {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if _, exists := seen[host]; exists {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	sort.Strings(out)
	return out
}
