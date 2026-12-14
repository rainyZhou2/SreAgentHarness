package evidenceplan

import "strings"

// Archetype maps a domain hypothesis class (both English and Chinese SRE / AI
// Infra terms) to the concrete read-only observations and tools that can
// confirm or refute it (§6.4 / §5.3).
//
// Relying purely on surface stem overlap fails when a hypothesis says "uncached
// long prompt spike" while the distinguishing tool is prometheus.query or
// inference.diagnose (prompt_tokens_per_s, cache_hit_rate), or when hypotheses
// are written in Chinese ("未缓存输入增加", "Decode 反压", "调度等待").
type Archetype struct {
	ID           string
	TriggerTerms []string
	// Tools maps tool names (or prefixes ending in "*") to their domain
	// relevance weight in (0, 1].
	Tools        map[string]float64
	Observations []string
}

var domainArchetypes = []Archetype{
	{
		ID: "uncached_prompt_spike",
		TriggerTerms: []string{
			"uncached", "prefix cache", "cache miss", "cache hit", "long prompt", "input length",
			"prefill compute", "未缓存", "前缀缓存", "命中率", "长输入", "prefill 计算",
		},
		Tools: map[string]float64{
			"inference.diagnose": 0.9,
			"prometheus.query":   0.95,
		},
		Observations: []string{"prompt_tokens_per_s", "cache_hit_rate", "prefill_queue"},
	},
	{
		ID: "decode_backpressure",
		TriggerTerms: []string{
			"decode backpressure", "decode queue", "tpot", "kv cache", "kv saturation", "stream stall",
			"decode 反压", "输出反压", "kv 占用", "流式停顿", "流式中断",
		},
		Tools: map[string]float64{
			"inference.diagnose": 0.95,
			"prometheus.query":   0.85,
		},
		Observations: []string{"tpot_p95", "kv_cache_usage", "decode_queue", "stream_break_ratio"},
	},
	{
		ID: "host_or_scheduling_wait",
		TriggerTerms: []string{
			"host wait", "off-cpu", "offcpu", "runqueue", "cpu scheduling", "nccl", "collective", "network wait",
			"调度等待", "主机等待", "跨节点等待", "运行队列",
		},
		Tools: map[string]float64{
			"inference.trace": 1.0,
			"otel.traces":     0.9,
			"otel.*":          0.85,
			"trace.*":         0.9,
		},
		Observations: []string{"request_spans", "host_offcpu_waits", "runqueue_latency"},
	},
	{
		ID: "gpu_hardware_fault",
		TriggerTerms: []string{
			"xid", "ecc", "nvlink", "fallen off the bus", "pcie replay", "gpu fault", "overheat", "thermal",
			"硬件故障", "掉卡", "显存错误", "过热",
		},
		Tools: map[string]float64{
			"gpu.status": 1.0,
			"k8s.events": 0.7,
		},
		Observations: []string{"DCGM_FI_DEV_XID_ERRORS", "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL", "DCGM_FI_DEV_GPU_TEMP"},
	},
	{
		ID: "version_or_config_regression",
		TriggerTerms: []string{
			"bad deploy", "regression", "new version", "canary", "release", "rollout", "config change",
			"版本回归", "新版本", "发布后", "配置变更",
		},
		Tools: map[string]float64{
			"gitops.history": 1.0,
			"gitops.*":       0.9,
			"cmdb.*":         0.8,
			"k8s.describe":   0.75,
		},
		Observations: []string{"deploy_revision_timeline", "canary_vs_baseline_error_rate"},
	},
	{
		ID: "downstream_dependency_latency",
		TriggerTerms: []string{
			"downstream", "rpc latency", "upstream timeout", "database slow", "connection pool",
			"下游", "依赖超时", "慢查询", "连接池",
		},
		Tools: map[string]float64{
			"otel.traces":       0.95,
			"trace.*":           0.95,
			"db.*":              0.9,
			"cmdb.dependencies": 0.8,
		},
		Observations: []string{"downstream_rpc_p99", "dependency_error_rate"},
	},
}

func matchArchetypes(statement string) []Archetype {
	lower := strings.ToLower(statement)
	var matched []Archetype
	for _, a := range domainArchetypes {
		for _, term := range a.TriggerTerms {
			if strings.Contains(lower, term) {
				matched = append(matched, a)
				break
			}
		}
	}
	return matched
}

func archetypeRelevance(toolName string, toolTopics map[string]bool, archetypes []Archetype) (float64, []string) {
	if len(archetypes) == 0 {
		return 0, nil
	}
	best := 0.0
	var obs []string
	seenObs := map[string]bool{}
	for _, a := range archetypes {
		w := 0.0
		for pattern, weight := range a.Tools {
			if strings.HasSuffix(pattern, "*") {
				if strings.HasPrefix(toolName, strings.TrimSuffix(pattern, "*")) && weight > w {
					w = weight
				}
			} else if toolName == pattern && weight > w {
				w = weight
			}
		}
		// Also match if tool's declared topics explicitly name one of the archetype's target observations.
		if w == 0 {
			for _, o := range a.Observations {
				for tok := range tokens(strings.ReplaceAll(o, "_", " ")) {
					if toolTopics[tok] {
						w = max(w, 0.85)
					}
				}
			}
		}
		if w > 0 {
			if w > best {
				best = w
			}
			for _, o := range a.Observations {
				if !seenObs[o] {
					seenObs[o] = true
					obs = append(obs, o)
				}
			}
		}
	}
	return best, obs
}
