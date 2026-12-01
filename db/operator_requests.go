package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/notify"
)

//go:embed operator_requests.sql
var operatorRequestsSchema string

const IntentBlockedOperator = "waiting_operator"

var ErrOperatorRequestConflict = errors.New("operator request is no longer open")
var operatorFieldName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

type OperatorField struct {
	Name     string `json:"name"`
	Label    string `json:"label"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

type OperatorRequest struct {
	ID             int64           `json:"id"`
	TaskID         int64           `json:"task_id"`
	IntentID       *int64          `json:"intent_id,omitempty"`
	Category       string          `json:"category"`
	Severity       string          `json:"severity"`
	Fingerprint    string          `json:"fingerprint"`
	Scope          string          `json:"scope,omitempty"`
	Title          string          `json:"title"`
	Detail         string          `json:"detail"`
	RequiredFields []OperatorField `json:"required_fields"`
	Status         string          `json:"status"`
	Resolution     json.RawMessage `json:"resolution,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	ResolvedAt     *time.Time      `json:"resolved_at,omitempty"`
}

func (r *OperatorRequest) Validate() error {
	switch r.Category {
	case "network_unreachable", "auth_required", "proxy_or_vpn", "scope_confirm", "env_missing", "other":
	default:
		return errors.New("无效求助类别")
	}
	switch r.Severity {
	case "blocking_task", "blocking_intent", "advisory":
	default:
		return errors.New("无效求助级别")
	}
	if r.Severity == "blocking_intent" && (r.IntentID == nil || *r.IntentID <= 0) {
		return errors.New("意图级求助必须绑定当前意图")
	}
	r.Title = strings.TrimSpace(r.Title)
	if r.Title == "" || len(r.Title) > 512 || len(r.Detail) > 8192 || len(r.Scope) > 512 || len(r.RequiredFields) > 16 {
		return errors.New("求助标题、详情或字段超出限制")
	}
	seen := map[string]bool{}
	for _, f := range r.RequiredFields {
		if !operatorFieldName.MatchString(f.Name) || seen[f.Name] || len(f.Label) > 256 {
			return errors.New("求助字段名无效或重复")
		}
		seen[f.Name] = true
		switch f.Type {
		case "text", "password", "cookie", "token", "url":
		default:
			return errors.New("无效求助字段类型")
		}
	}
	scope := strings.ToLower(strings.TrimSpace(r.Scope))
	if strings.Contains(scope, "://") {
		parsed, err := url.Parse(scope)
		if err != nil || parsed.User != nil || parsed.Hostname() == "" {
			return errors.New("求助 scope 必须是主机名或环境组件，不能含凭据")
		}
		scope = parsed.Hostname()
	}
	if strings.ContainsAny(scope, "/@?#\r\n") {
		return errors.New("求助 scope 必须是主机名或环境组件")
	}
	r.Scope = scope
	for _, field := range r.RequiredFields {
		if (field.Name == "username" || field.Name == "password" || field.Name == "cookie" || field.Name == "token") && scope == "" {
			return errors.New("凭据求助必须在 scope 中指定目标主机")
		}
	}
	if scope == "" {
		scope = r.Title
	}
	sum := sha256.Sum256([]byte(r.Category + "\x00" + r.Severity + "\x00" + scope))
	r.Fingerprint = hex.EncodeToString(sum[:])
	if r.RequiredFields == nil {
		r.RequiredFields = []OperatorField{}
	}
	return nil
}

const operatorColumns = `id,task_id,intent_id,category,severity,fingerprint,scope,title,detail,required_fields,status,resolution,created_at,resolved_at`

func scanOperator(row interface{ Scan(...any) error }) (*OperatorRequest, error) {
	r := &OperatorRequest{}
	var fields, resolution []byte
	err := row.Scan(&r.ID, &r.TaskID, &r.IntentID, &r.Category, &r.Severity, &r.Fingerprint, &r.Scope, &r.Title, &r.Detail, &fields, &r.Status, &resolution, &r.CreatedAt, &r.ResolvedAt)
	if err != nil {
		return nil, err
	}
	r.Resolution = resolution
	if err = json.Unmarshal(fields, &r.RequiredFields); err != nil {
		return nil, err
	}
	return r, nil
}

func (d *DB) CreateOperatorRequest(ctx context.Context, taskID int64, r OperatorRequest) (*OperatorRequest, bool, error) {
	if err := r.Validate(); err != nil {
		return nil, false, err
	}
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	var expID int64
	if err = tx.QueryRowContext(ctx, `SELECT exploration_id FROM tasks WHERE id=$1 AND deleted_at IS NULL AND archived_at IS NULL FOR UPDATE`, taskID).Scan(&expID); err != nil {
		return nil, false, err
	}
	if r.IntentID != nil {
		var owned bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM exploration_nodes WHERE id=$1 AND exploration_id=$2 AND kind='intent')`, *r.IntentID, expID).Scan(&owned)
		if err != nil {
			return nil, false, err
		}
		if !owned {
			return nil, false, errors.New("求助意图不属于当前任务")
		}
	}
	fields, _ := json.Marshal(r.RequiredFields)
	created := true
	item, err := scanOperator(tx.QueryRowContext(ctx, `INSERT INTO operator_requests(task_id,intent_id,category,severity,fingerprint,scope,title,detail,required_fields)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(task_id,fingerprint) WHERE status='open' DO NOTHING RETURNING `+operatorColumns,
		taskID, r.IntentID, r.Category, r.Severity, r.Fingerprint, r.Scope, utf8Clean(r.Title), utf8Clean(r.Detail), string(fields)))
	if errors.Is(err, sql.ErrNoRows) {
		created = false
		item, err = scanOperator(tx.QueryRowContext(ctx, `SELECT `+operatorColumns+` FROM operator_requests WHERE task_id=$1 AND fingerprint=$2 AND status='open'`, taskID, r.Fingerprint))
	}
	if err != nil {
		return nil, false, err
	}
	if r.IntentID != nil && r.Severity == "blocking_intent" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO operator_request_intents(request_id,intent_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, item.ID, *r.IntentID); err != nil {
			return nil, false, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE exploration_nodes SET state='paused',blocked_reason=$2 WHERE id=$1 AND state IN ('open','blocked')`, *r.IntentID, IntentBlockedOperator); err != nil {
			return nil, false, err
		}
	}
	if created {
		snap := notify.Snapshot{Kind: notify.EventOperatorInputRequired, TaskID: taskID, RequestID: item.ID, Name: "需要操作员输入：" + item.Title, Severity: "high", Summary: "任务遇到配置或执行阻塞，请打开任务页处理。"}
		raw, _ := json.Marshal(snap)
		if _, err = tx.ExecContext(ctx, `INSERT INTO notification_events(kind,finding_id,snapshot) VALUES($1,0,$2)`, snap.Kind, string(raw)); err != nil {
			return nil, false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, false, err
	}
	return item, created, nil
}

func (d *DB) ListOperatorRequests(ctx context.Context, taskID int64) ([]OperatorRequest, error) {
	rows, err := d.QueryContext(ctx, `SELECT `+operatorColumns+` FROM operator_requests WHERE task_id=$1 ORDER BY (status='open') DESC,id DESC LIMIT 200`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []OperatorRequest{}
	for rows.Next() {
		r, err := scanOperator(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, *r)
	}
	return items, rows.Err()
}

// OperatorConfig is host-only configuration, never serialized to the API or
// activity stream. Runtime configuration must not use the paged UI history.
type OperatorConfig struct {
	RequestID int64
	Scope     string
	Values    map[string]string
}

func (d *DB) ResolvedOperatorConfigs(ctx context.Context, taskID int64) ([]OperatorConfig, error) {
	rows, err := d.QueryContext(ctx, `SELECT r.id,r.scope,v.sealed_values
FROM operator_requests r JOIN operator_request_vault v ON v.request_id=r.id
WHERE r.task_id=$1 AND r.status='resolved' ORDER BY r.resolved_at DESC,r.id DESC`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var configs []OperatorConfig
	for rows.Next() {
		var config OperatorConfig
		var sealed string
		if err := rows.Scan(&config.RequestID, &config.Scope, &sealed); err != nil {
			return nil, err
		}
		plain, err := d.openConfigText(fmt.Sprintf("operator_request:%d:%d", taskID, config.RequestID), sealed)
		if err != nil {
			return nil, fmt.Errorf("求助 #%d 的加密配置不可用", config.RequestID)
		}
		if err := json.Unmarshal([]byte(plain), &config.Values); err != nil {
			return nil, fmt.Errorf("求助 #%d 的配置格式无效", config.RequestID)
		}
		configs = append(configs, config)
	}
	return configs, rows.Err()
}

func (d *DB) ResolveOperatorRequest(ctx context.Context, taskID, id int64, values map[string]string, dismiss bool) (*OperatorRequest, error) {
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var expID int64
	if err = tx.QueryRowContext(ctx, `SELECT exploration_id FROM tasks WHERE id=$1 AND deleted_at IS NULL AND archived_at IS NULL FOR UPDATE`, taskID).Scan(&expID); err != nil {
		return nil, err
	}
	r, err := scanOperator(tx.QueryRowContext(ctx, `SELECT `+operatorColumns+` FROM operator_requests WHERE task_id=$1 AND id=$2 FOR UPDATE`, taskID, id))
	if err != nil {
		return nil, err
	}
	if r.Status != "open" {
		return nil, ErrOperatorRequestConflict
	}
	resolution := map[string]string{}
	if !dismiss {
		allowed := map[string]bool{}
		for _, f := range r.RequiredFields {
			allowed[f.Name] = true
			if f.Required && strings.TrimSpace(values[f.Name]) == "" {
				return nil, fmt.Errorf("请填写字段 %s", f.Name)
			}
		}
		for key, value := range values {
			if key == "proxy" && value != "" {
				proxy, err := url.Parse(value)
				if err != nil || proxy.Hostname() == "" || (proxy.Scheme != "http" && proxy.Scheme != "https" && proxy.Scheme != "socks5" && proxy.Scheme != "socks5h") {
					return nil, errors.New("代理地址格式无效")
				}
			}
			if !allowed[key] || len(value) > 16384 {
				return nil, errors.New("输入字段无效或过长")
			}
		}
		if len(values) > 0 {
			if d.configCipher == nil {
				return nil, fmt.Errorf("保存求助凭据需要配置 %s", ConfigMasterKeyEnv)
			}
			raw, _ := json.Marshal(values)
			sealed, err := d.sealConfigText(fmt.Sprintf("operator_request:%d:%d", taskID, id), string(raw))
			if err != nil {
				return nil, err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO operator_request_vault(request_id,sealed_values) VALUES($1,$2)`, id, sealed); err != nil {
				return nil, err
			}
			resolution["vault_ref"] = fmt.Sprintf("operator:%d:%d", taskID, id)
		}
	}
	status := "resolved"
	if dismiss {
		status = "dismissed"
	}
	raw, _ := json.Marshal(resolution)
	if _, err = tx.ExecContext(ctx, `UPDATE operator_requests SET status=$3,resolution=$4,resolved_at=now() WHERE task_id=$1 AND id=$2`, taskID, id, status, string(raw)); err != nil {
		return nil, err
	}
	// An intent blocked by more than one open request stays parked.
	if _, err = tx.ExecContext(ctx, `UPDATE exploration_nodes n SET state='open',blocked_reason='' WHERE n.exploration_id=$1 AND n.state='paused' AND n.blocked_reason=$2
AND EXISTS(SELECT 1 FROM operator_request_intents WHERE request_id=$3 AND intent_id=n.id)
AND NOT EXISTS(SELECT 1 FROM operator_request_intents b JOIN operator_requests r ON r.id=b.request_id WHERE b.intent_id=n.id AND r.status='open')`, expID, IntentBlockedOperator, id); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	r.Status = status
	r.Resolution = raw
	return r, nil
}

func (s *ExplorationStore) WaitingOperator(ctx context.Context, id int64) (bool, error) {
	var waiting bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM operator_request_intents b JOIN operator_requests r ON r.id=b.request_id JOIN exploration_nodes n ON n.id=b.intent_id WHERE n.exploration_id=$1 AND b.intent_id=$2 AND r.status='open')`, s.expID, id).Scan(&waiting)
	return waiting, err
}

// OperatorValues is a host-only accessor; tool results expose handles, not values.
func (d *DB) OperatorValues(ctx context.Context, taskID, id int64) (map[string]string, error) {
	var sealed string
	err := d.QueryRowContext(ctx, `SELECT v.sealed_values FROM operator_request_vault v JOIN operator_requests r ON r.id=v.request_id WHERE r.task_id=$1 AND r.id=$2 AND r.status='resolved'`, taskID, id).Scan(&sealed)
	if err != nil {
		return nil, err
	}
	plain, err := d.openConfigText(fmt.Sprintf("operator_request:%d:%d", taskID, id), sealed)
	if err != nil {
		return nil, err
	}
	var values map[string]string
	err = json.Unmarshal([]byte(plain), &values)
	return values, err
}

func (d *DB) OperatorRequestRunning(ctx context.Context, taskID, id int64) (bool, error) {
	var running bool
	err := d.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM operator_request_intents b JOIN operator_requests r ON r.id=b.request_id JOIN exploration_nodes n ON n.id=b.intent_id WHERE r.task_id=$1 AND r.id=$2 AND n.state='running')`, taskID, id).Scan(&running)
	return running, err
}

func (d *DB) HasBlockingOperatorRequests(ctx context.Context, taskID int64) (bool, error) {
	var waiting bool
	err := d.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM operator_requests WHERE task_id=$1 AND status='open' AND severity='blocking_task')`, taskID).Scan(&waiting)
	return waiting, err
}
