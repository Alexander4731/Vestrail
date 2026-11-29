package db

import "encoding/json"

type PlannerTrigger struct {
	Sequence uint64          `json:"seq"`
	Event    json.RawMessage `json:"event"`
}

// The exploration row lock serializes sequence allocation and publication, so a
// later visible sequence can never acknowledge an earlier uncommitted event.
func (s *ExplorationStore) AppendPlannerTrigger(event json.RawMessage) error {
	_, err := s.db.Exec(`UPDATE explorations SET
 planner_pending=planner_pending || jsonb_build_array(jsonb_build_object('seq',planner_trigger_seq+1,'event',$2::jsonb)),
 planner_trigger_seq=planner_trigger_seq+1 WHERE id=$1`, s.expID, jsonbClean(event))
	return err
}

func (s *ExplorationStore) PendingPlannerTriggers() ([]PlannerTrigger, error) {
	rows, err := s.db.Query(`SELECT item FROM explorations,
 LATERAL jsonb_array_elements(planner_pending) WITH ORDINALITY AS entry(item,position)
 WHERE id=$1 ORDER BY position LIMIT 128`, s.expID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PlannerTrigger
	for rows.Next() {
		var data []byte
		var item PlannerTrigger
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &item); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *ExplorationStore) AckPlannerTriggers(sequence uint64) error {
	_, err := s.db.Exec(`UPDATE explorations SET
 planner_pending=COALESCE((SELECT jsonb_agg(item ORDER BY position)
 FROM jsonb_array_elements(planner_pending) WITH ORDINALITY AS entry(item,position)
 WHERE (item->>'seq')::bigint > $2),'[]'::jsonb),
 planner_ack_seq=GREATEST(planner_ack_seq,$2) WHERE id=$1`, s.expID, sequence)
	return err
}

func (s *ExplorationStore) SavePlannerInputVersions(versions map[int64]int) error {
	data, err := json.Marshal(versions)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(`UPDATE explorations SET planner_input_versions=$2 WHERE id=$1`, s.expID, data)
	return err
}

func (s *ExplorationStore) LoadPlannerInputVersions() (map[int64]int, error) {
	var data []byte
	if err := s.db.QueryRow(`SELECT COALESCE(planner_input_versions,'{}'::jsonb) FROM explorations WHERE id=$1`, s.expID).Scan(&data); err != nil {
		return nil, err
	}
	out := map[int64]int{}
	if len(data) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, err
	}
	return out, nil
}
