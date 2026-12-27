import { useEffect, useMemo, useRef, useState } from "react";
import mermaidURL from "mermaid/dist/mermaid.min.js?url";

import { useTheme } from "../../hooks/useTheme";
import { useI18n } from "../../i18n/I18nProvider";

const maxSourceLength = 32_768;

// The renderer has an opaque origin and no access to the desktop bindings.
// Send source as text after the frame loads, never as executable markup.
function frameDocument(dark: boolean) {
  const nonce = crypto.randomUUID().replaceAll("-", "");
  const script = new URL(mermaidURL, document.baseURI).href
    .replaceAll("&", "&amp;")
    .replaceAll('"', "&quot;");
  return `<!doctype html><html><head>
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'nonce-${nonce}'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<style>body{margin:0;text-align:center}svg{max-width:100%;height:auto;pointer-events:none}</style>
</head><body><div id="chart"></div>
<script nonce="${nonce}" src="${script}"></script>
<script nonce="${nonce}">
addEventListener("message",async e=>{
  if(e.source!==parent||typeof e.data!=="string")return;
  try {
    mermaid.initialize({startOnLoad:false,securityLevel:"strict",theme:"${dark ? "dark" : "default"}",maxTextSize:${maxSourceLength},maxEdges:300,suppressErrorRendering:true});
    const {svg}=await mermaid.render("diagram",e.data);
    const chart=document.getElementById("chart");
    chart.innerHTML=svg;
    new ResizeObserver(()=>parent.postMessage({height:chart.offsetHeight},"*")).observe(chart);
  }catch{parent.postMessage({failed:true},"*")}
},{once:true});
</script></body></html>`;
}

export function Diagram({ source }: { source: string }) {
  const { locale } = useI18n();
  const { resolved } = useTheme();
  const frame = useRef<HTMLIFrameElement>(null);
  const documentText = useMemo(() => frameDocument(resolved === "dark"), [resolved]);
  const [height, setHeight] = useState(0);
  useEffect(() => {
    const onMessage = (event: MessageEvent) => {
      if (!frame.current || event.source !== frame.current.contentWindow) return;
      if (event.data?.failed === true) setHeight(-1);
      else if (Number.isFinite(event.data?.height))
        setHeight(Math.min(1200, Math.max(60, event.data.height)));
    };
    window.addEventListener("message", onMessage);
    return () => window.removeEventListener("message", onMessage);
  }, []);

  if (source.length > maxSourceLength || height < 0) {
    return (
      <p role="status">
        {locale === "zh" ? "无法渲染图表，请查看源码。" : "Diagram unavailable. See the source below."}
      </p>
    );
  }

  return (
    <iframe
      ref={frame}
      title={locale === "zh" ? "Mermaid 图表" : "Mermaid diagram"}
      sandbox="allow-scripts"
      srcDoc={documentText}
      onLoad={() => frame.current?.contentWindow?.postMessage(source, "*")}
      referrerPolicy="no-referrer"
      style={{ border: 0, width: "100%", height: height || 1 }}
    />
  );
}
