package repo

import "agentflow/internal/domain"

// Delivery artifacts bind a successful execution round to its own MRs. Later
// unrelated runs and an issue's editable UpdatedAt must not rewrite that cohort.
func (r *AnalyticsRepo) businessDeliveryMRs(runs []domain.Run) (map[string][]domain.DeliveryMR, error) {
	ids := make([]string, 0, len(runs))
	byID := map[string]domain.Run{}
	for _, run := range runs {
		ids = append(ids, run.ID)
		byID[run.ID] = run
	}
	for start := 0; start < len(ids); start += 500 {
		var rows []runArtifactRow
		if err := r.DB.Select("id", "run_id", "node_id", "name", "path", "content", "created_at").
			Where("run_id IN ? AND content LIKE ? AND name NOT LIKE ? AND name NOT LIKE ?", ids[start:min(start+500, len(ids))], "%merge_requests/%", "%patch%", "%diff%").
			Order("created_at, id").Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			run := byID[row.RunID]
			run.Artifacts = append(run.Artifacts, domain.Artifact{ID: row.ID, NodeID: row.NodeID, Name: row.Name, Path: row.Path, Content: row.Content})
			byID[row.RunID] = run
		}
	}
	out := map[string][]domain.DeliveryMR{}
	for id, run := range byID {
		out[id] = domain.ResolveRunDeliveryMRs(run, nil)
	}
	return out, nil
}
