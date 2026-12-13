# Security policy / 安全报告

Security fixes target the current main branch. No older maintenance branches are currently designated. Use the [private vulnerability reporting page](https://github.com/rainyZhou2/SreAgentHarness/security/advisories/new) if enabled. If unavailable, contact a maintainer through a verified private channel or open a public issue requesting a private contact **without disclosing the vulnerability**.

安全修复以当前 main 分支为目标，目前未指定旧版本维护分支。优先通过 GitHub 私密漏洞报告入口提交。若入口未启用，请通过已核实的私密渠道联系维护者，或仅公开请求联系方式，切勿在公开 Issue 中披露漏洞。

Include the affected revision, deployment mode, tenant or permission boundary, observed impact and a minimal sanitized reproduction. Never attach tokens, kubeconfig, user prompts, customer traces or unredacted incident exports. Restrict testing to systems you own or are authorized to test.

请提供受影响的提交、部署方式、涉及的权限边界、实际影响和最小脱敏复现。不要提交凭据、集群配置、用户请求或真实事故原始数据。仅在已获授权的环境测试。

Maintainers should confirm receipt privately, assess affected versions, reproduce in isolation and coordinate a fix and disclosure with the reporter. Include upgrade and mitigation instructions when publishing an advisory.

维护者应私下确认收到报告、评估受影响版本、在隔离环境复现，并与报告人协调修复和披露时间。发布公告时附升级和缓解说明。
