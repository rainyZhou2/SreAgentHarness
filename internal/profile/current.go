package profile

const (
	DefaultID            = "sre-diagnosis"
	DefaultVersion int64 = 10
	DefaultSpec          = `{"strategy":"llm","tools":["*"],"max_steps":40,"prompt_prefix_version":"sre-prefix-v6","capability_map":true}`
)
