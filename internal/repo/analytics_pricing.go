package repo

import (
	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

func analyticsPricedRun(run domain.Run) domain.Run { return analyticsreport.PricedRun(run) }
func usageCostKnown(usage domain.TokenUsage) bool  { return analyticsreport.UsageCostKnown(usage) }
