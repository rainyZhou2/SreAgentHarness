package incident

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/work"
)

// PostmortemStatus describes drafting and human publication independently.
type PostmortemStatus string

const (
	PostmortemNotStarted     PostmortemStatus = "NOT_STARTED"
	PostmortemDrafting       PostmortemStatus = "DRAFTING"
	PostmortemReviewRequired PostmortemStatus = "REVIEW_REQUIRED"
	PostmortemPublished      PostmortemStatus = "PUBLISHED"
)

// PostmortemView points to the reviewed Postmortem Work.
type PostmortemView struct {
	Status     PostmortemStatus `json:"status"`
	WorkID     string           `json:"work_id,omitempty"`
	WorkStatus work.Status      `json:"work_status,omitempty"`
	Stage      string           `json:"stage,omitempty"`
}

func projectPostmortem(incident work.Work, postmortems []work.Work) (PostmortemView, error) {
	if len(postmortems) > 200 {
		return PostmortemView{}, fmt.Errorf("incident %s has more than 200 postmortem records: %w", incident.ID, work.ErrLimit)
	}
	for _, candidate := range postmortems {
		if !belongsToGeneration(incident, candidate) || candidate.IsImprovement() {
			continue
		}
		if candidate.Template.ID != work.TemplatePostmortem {
			continue
		}
		view := PostmortemView{Status: PostmortemDrafting, WorkID: candidate.ID, WorkStatus: candidate.Status}
		for i, stage := range candidate.Template.Stages {
			if stage.ID != "review" || stage.Type != work.StageConfirm {
				continue
			}
			view.Stage = stage.ID
			switch {
			case candidate.Status == work.StatusSucceeded && candidate.Stage > i:
				view.Status = PostmortemPublished
			case !candidate.Status.Terminal() && candidate.Stage == i:
				view.Status = PostmortemReviewRequired
			}
			break
		}
		return view, nil
	}
	return PostmortemView{Status: PostmortemNotStarted}, nil
}

func belongsToGeneration(root, w work.Work) bool {
	gen := w.Goal.Labels["source_generation"]
	return w.TenantID == root.TenantID && w.ParentID == "" && w.Goal.Labels["source_work"] == root.ID && (gen == strconv.Itoa(root.Generation) || gen == "" && root.Generation == 1)
}

type Remediation struct {
	Total      int `json:"total"`
	Accepted   int `json:"accepted"`
	Failed     int `json:"failed"`
	Cancelled  int `json:"cancelled"`
	Overdue    int `json:"overdue"`
	Unassigned int `json:"unassigned"`
	Unverified int `json:"unverified"`
}

func (m Remediation) Complete() bool { return m.Total > 0 && m.Accepted == m.Total }

func (m *Remediation) Add(other Remediation) {
	m.Total += other.Total
	m.Accepted += other.Accepted
	m.Failed += other.Failed
	m.Cancelled += other.Cancelled
	m.Overdue += other.Overdue
	m.Unassigned += other.Unassigned
	m.Unverified += other.Unverified
}
func accepted(w work.Work) bool {
	return w.Status == work.StatusSucceeded && (!w.HighRiskImprovement() || w.MachineSuccess())
}

// Progress keeps publication and acceptance independent, including when
// a previous generation still has pending handoff responsibilities.
func Progress(root work.Work, related []work.Work, now time.Time) (PostmortemView, Remediation, error) {
	pm, err := projectPostmortem(root, related)
	var m Remediation
	if err != nil {
		return pm, m, err
	}
	for _, w := range related {
		if !belongsToGeneration(root, w) || !w.IsImprovement() {
			continue
		}
		m.Total++
		switch w.Status {
		case work.StatusSucceeded:
			if accepted(w) {
				m.Accepted++
			} else {
				m.Unverified++
			}
		case work.StatusFailed:
			m.Failed++
		case work.StatusCancelled:
			m.Cancelled++
		default:
			if w.ImprovementOverdue(now) {
				m.Overdue++
			}
			if strings.TrimSpace(w.Goal.Labels["owner"]) == "" || w.Goal.Deadline == nil {
				m.Unassigned++
			}
		}
	}
	return pm, m, nil
}
