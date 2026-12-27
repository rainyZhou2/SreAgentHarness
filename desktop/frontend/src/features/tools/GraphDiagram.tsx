import { useMemo } from "react";

import type { GraphData } from "../../bridge/extensions";
import { truncateTitle } from "../../lib/format";
import { useToolText } from "./labels";

type Point = { x: number; y: number; depth: number };

function layout({ nodes, edges }: GraphData, focus: string) {
  const direct = new Set<string>();
  for (const edge of edges) {
    if (edge.src === focus) direct.add(edge.dst);
    if (edge.dst === focus) direct.add(edge.src);
  }
  const rest = nodes.filter((node) => node.ref !== focus);
  const shown = [
    ...nodes.filter((node) => node.ref === focus),
    ...rest.filter((node) => direct.has(node.ref)),
    ...rest.filter((node) => !direct.has(node.ref)),
  ].slice(0, 60);
  const rings = [
    shown.slice(0, 1),
    shown.slice(1).filter((node) => direct.has(node.ref)),
    shown.slice(1).filter((node) => !direct.has(node.ref)),
  ];
  const points = new Map<string, Point>();
  rings.forEach((ring, depth) => {
    const radius = depth === 0 ? 0 : depth === 1 && rings[2].length ? 120 : 205;
    ring.forEach((node, index) => {
      const angle = (2 * Math.PI * index) / ring.length - Math.PI / 2 + (depth === 2 ? 0.2 : 0);
      points.set(node.ref, { x: 280 + radius * Math.cos(angle), y: 250 + radius * Math.sin(angle), depth });
    });
  });
  return { shown, points };
}

export function GraphDiagram({
  data,
  focus,
  onFocus,
}: {
  data: GraphData;
  focus: string;
  onFocus: (ref: string) => void;
}) {
  const { text } = useToolText();
  const { shown, points } = useMemo(() => layout(data, focus), [data, focus]);
  return (
    <div className="ext-canvas">
      <svg viewBox="0 0 560 500" role="group" aria-label={text("graph")}>
        {data.edges.map((edge, i) => {
          const a = points.get(edge.src),
            b = points.get(edge.dst);
          if (!a || !b) return null;
          return (
            <line
              key={i}
              className="ext-graph-edge"
              data-source={edge.source}
              x1={a.x}
              y1={a.y}
              x2={b.x}
              y2={b.y}
            >
              <title>{edge.relation}</title>
            </line>
          );
        })}
        {shown.map((node) => {
          const p = points.get(node.ref)!;
          const active = focus === node.ref;
          const label = node.label || node.ref;
          return (
            <g
              key={node.ref}
              className="ext-node"
              role="button"
              aria-label={label}
              aria-pressed={active}
              tabIndex={0}
              data-kind={node.kind}
              transform={`translate(${p.x} ${p.y})`}
              onClick={() => onFocus(node.ref)}
              onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  onFocus(node.ref);
                }
              }}
            >
              <title>{node.ref}</title>
              <circle r={active ? 14 : 9} />
              {(active || (p.depth === 1 && shown.length <= 14)) && (
                <text y={active ? 36 : 28} textAnchor="middle">
                  {truncateTitle(label, active ? 26 : 15)}
                </text>
              )}
            </g>
          );
        })}
      </svg>
      {(data.truncated || shown.length < data.nodes.length) && (
        <p className="note">
          {text("truncated")} · {shown.length}
        </p>
      )}
    </div>
  );
}
