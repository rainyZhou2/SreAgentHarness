#!/usr/bin/env ruby
require "json"
require "yaml"
require "open3"
require "tempfile"

chart = File.expand_path("..", __dir__)
helm = ENV.fetch("HELM", "helm")
roles = %w[original mitigation correction]
values = YAML.safe_load(File.read(File.join(__dir__, "values.yaml")))

def check(ok, message)
  abort(message) unless ok
end

run = lambda do |cmd, v, valid=true|
  Tempfile.create(["experiment-values", ".json"]) do |f|
    f.write(JSON.generate(v))
    f.flush
    out, err, status = Open3.capture3(helm, *cmd, chart, "--namespace", "lab", "-f", f.path)
    check(status.success? == valid, "Unexpected #{cmd} result #{err} #{out[0, 240]}")
    out
  end
end
run.call(%w[lint --strict], values)
template = %w[template check]
docs = YAML.load_stream(run.call(template, values))
by_kind = docs.group_by { |d| d.fetch("kind") }
check(docs.length == 18, "Unexpected resources")
check(by_kind.fetch("PersistentVolumeClaim").first.dig("metadata","annotations","helm.sh/resource-policy") == "keep", "Receipt history would be deleted")
config = JSON.parse(by_kind.fetch("ConfigMap").first.dig("data","config.json"))
check(config.reject { |k,_| k == "variants" } == values["config"], "Config was overwritten")
check(config["variants"].map { |v| v["value"] } == roles, "Wrong order")
deployments = by_kind.fetch("Deployment").to_h { |d| [d.dig("metadata","name"), d["spec"]] }
services = by_kind.fetch("Service").to_h { |d| [d.dig("metadata","name"), d["spec"]] }
check(deployments.length == 7 && services.keys.sort == deployments.keys.sort, "Missing isolated services")
deployments.each do |name, d|
  pod = d.dig("template","spec")
  check(d["replicas"] == 1 && d.dig("strategy","type") == "Recreate", "Overlapping replicas")
  check(d.dig("selector","matchLabels") == services[name]["selector"], "Selector mismatch")
  check(pod["automountServiceAccountToken"] == false && pod.dig("securityContext","runAsUser") == 65532, "Excess privilege")
  c = pod.fetch("containers").first
  check(c.dig("securityContext","allowPrivilegeEscalation") == false && c.dig("securityContext","capabilities","drop") == ["ALL"], "Unsafe container")
  if name.end_with?("-observer")
    check(c["image"] == values["image"] && c["command"] == ["/harness-observer"], "Wrong executable")
    check(c.dig("readinessProbe","httpGet","path") == "/readyz" && c.dig("livenessProbe","httpGet","scheme") == "HTTPS", "Invalid probes")
    check(c["volumeMounts"].map { |m| m["mountPath"] }.sort == %w[/auth /config /data /tls /trust], "Missing observer volumes")
    next
  end
  variant = config["variants"].find { |v| v["urls"].include?("https://#{name}:8443") }
  check(variant && variant["urls"].uniq.length == 2, "Variant URLs mismatch")
  original = values["variants"].fetch(variant["value"])
  env = c["env"].to_h { |v| [v.fetch("name"),v] }
  check(c["image"] == original["image"] && env.dig("SRE_UNIT","valueFrom","fieldRef","fieldPath") == "metadata.uid", "Unit identity mismatch")
  check(env.dig("SRE_DIGEST","value") == original["digest"] && env.dig("SRE_VALUE","value") == variant["value"] && variant["digest"] == original["digest"], "Variant identity mismatch")
  check(pod["volumes"].length == 1 && pod["volumes"].first.dig("secret","secretName") == "#{name}-tls", "Unit access to shared credentials")
end
policy = by_kind.fetch("NetworkPolicy").find { |p| p.dig("metadata","name").end_with?("-units") }.fetch("spec")
check(policy["egress"] == [] && policy.dig("ingress",0,"from",0,"podSelector","matchLabels","app.kubernetes.io/component") == "observer", "Network isolation absent")
reused = YAML.load_stream(run.call(template, values.merge("existingClaim"=>"saved")))
check(reused.any? { |o| o["kind"] == "Deployment" && o.dig("spec","template","spec","volumes").any? { |v| v.dig("persistentVolumeClaim","claimName") == "saved" } }, "Missing pre-existing receipt mount")
check(reused.none? { |o| o["kind"] == "PersistentVolumeClaim" }, "Unexpected PVC recreation")
[
  {"image" => "observer:latest"},
  {"config" => {"variants" => []}},
  {"variants" => {"original" => nil}},
  {"variants" => {"extra" => {}}},
  {"variants" => {"correction" => {"image" => "unit:latest"}}},
  {"variants" => {"correction" => {"digest" => "sha256:invalid"}}},
  {"variants" => {"correction" => {"digest" => values["variants"]["original"]["digest"]}}},
  {"variants" => {"correction" => {"value" => "original"}}}
].each do |bad|
  base = JSON.parse(JSON.generate(values))
  bad.each do |key,val|
    if key == "variants"
      val.each { |k,v| base[key][k] = v && base[key].fetch(k,{}).merge(v) }
    else
      base[key] = val
    end
  end
  run.call(template, base, false)
end
puts "Observer chart rendering, isolation, receipt retention and rejection cases passed"
