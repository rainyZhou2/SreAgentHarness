import { screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { SafeMarkdown } from "../components/ui/SafeMarkdown";
import { renderWithProviders } from "./render";

describe("SafeMarkdown", () => {
  it("renders images, link cards and code blocks", () => {
    renderWithProviders(
      <SafeMarkdown
        text={[
          "![forecast chart](https://example.com/chart.png)",
          "",
          "Source: https://api.example.com/v1/forecast?lat=39.9",
          "",
          "```ts",
          "const ok = true;",
          "```",
        ].join("\n")}
      />,
    );

    const image = screen.getByRole("img", { name: "forecast chart" });
    expect(image).toHaveAttribute("loading", "lazy");
    expect(screen.getByText("api.example.com")).toBeInTheDocument();
    expect(screen.getByText(/api\.example\.com/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy" })).toBeInTheDocument();
    expect(screen.getByText("ts")).toBeInTheDocument();
  });
});

it("typesets inline and display math without trusting commands", () => {
  const { container } = renderWithProviders(
    <SafeMarkdown text={"$a^2$\n\n$$\nx=y\n$$\n\n$\\href{javascript:alert(1)}{link}$"} />,
  );
  expect(container.querySelector(".katex")).not.toBeNull();
  expect(container.querySelector(".katex-display")).not.toBeNull();
  expect(container.querySelector("a")).toBeNull();
});

it("isolates diagrams from the desktop and retains a readable source", () => {
  const source = 'flowchart LR\nA --> B\n</script><script>alert(1)</script>';
  renderWithProviders(<SafeMarkdown text={"```mermaid\n" + source + "\n```"} />);
  const frame = screen.getByTitle("Mermaid diagram");
  expect(frame).toHaveAttribute("sandbox", "allow-scripts");
  expect(frame.getAttribute("srcdoc")).not.toContain("alert(1)");
  expect(frame.getAttribute("srcdoc")).toContain("default-src 'none'");
  expect(screen.getByText(/A --> B/)).toBeInTheDocument();
});
