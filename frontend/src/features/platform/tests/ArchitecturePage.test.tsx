import { act, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { setViewport } from "../../../test/setup";
import { ArchitecturePage } from "../pages/Architecture";

const NAMES = [
  "Customers",
  "React Frontend",
  "NGINX API Gateway",
  "Chat Service",
  "Apache Kafka",
  "Agent Orchestrator",
  "Eight Virtual Agents",
  "Human-Agent Queue",
  "Redis Cluster",
  "PostgreSQL",
  "Notification Service",
  "Analytics Service",
  "Audit Service",
  "Kubernetes",
];

const ADMIN: Session = {
  token: "jwt-admin",
  user: { id: "admin-acme", tenant_id: "acme", email: "admin@acme.example", name: "Avery Quinn", role: "admin" },
};

function renderArchitecture() {
  return renderWithProviders(<ArchitecturePage />, "/architecture");
}

describe("architecture visualization", () => {
  afterEach(() => {
    act(() => setViewport(1280));
  });

  it("renders every component, the legend, and the message flow", async () => {
    signInDemo();
    renderArchitecture();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    for (const name of NAMES) {
      expect(screen.getByRole("button", { name: new RegExp(name) })).toBeInTheDocument();
    }
    const legend = screen.getByRole("list", { name: "Architecture legend" });
    expect(legend).toHaveTextContent("Solid line: synchronous communication");
    expect(legend).toHaveTextContent("Dotted line: asynchronous Kafka communication");
    expect(legend).toHaveTextContent("Teal: application service");
    expect(legend).toHaveTextContent("Blue: infrastructure");
    expect(legend).toHaveTextContent("Cream: user interface");
    expect(legend).toHaveTextContent("Red: failed service");
    expect(legend).toHaveTextContent("Green: healthy service");
    const links = screen.getByRole("list", { name: "Communication types" });
    expect(links).toHaveTextContent("WebSocket");
    expect(links).toHaveTextContent("REST");
    expect(links).toHaveTextContent("gRPC");
    expect(links).toHaveTextContent("Kafka event");
    expect(links).toHaveTextContent("Redis session state");
    expect(links).toHaveTextContent("PostgreSQL durable storage");
    expect(screen.getByRole("heading", { name: "What happens when a customer sends a message?" })).toBeInTheDocument();
    expect(screen.getByText("Customer sends a message.")).toBeInTheDocument();
    expect(screen.getByText("The reply returns to the customer.")).toBeInTheDocument();
  });

  it("shows the selected component, including a simulated failure", async () => {
    const user = userEvent.setup();
    signInDemo();
    renderArchitecture();
    await screen.findByRole("button", { name: /Apache Kafka/ });
    await user.click(screen.getByRole("button", { name: /Apache Kafka/ }));
    const detail = screen.getByRole("region", { name: "Apache Kafka" });
    expect(detail).toHaveTextContent("Apache Kafka");
    expect(detail).toHaveTextContent("The event log between services");
    expect(detail).toHaveTextContent("Simulated");
    expect(screen.getByRole("button", { name: /Apache Kafka/ })).toHaveAttribute("aria-pressed", "true");

    const failed = screen.getByRole("button", { name: /Notification Service/ });
    expect(failed).toHaveTextContent("Failed");
    await user.click(failed);
    expect(screen.getByRole("region", { name: "Notification Service" })).toHaveTextContent("Kubernetes was not asked to stop this service");
  });

  it("stacks the map on a narrow viewport", async () => {
    signInDemo();
    act(() => setViewport(480));
    renderArchitecture();
    expect(await screen.findByRole("button", { name: /Chat Service/ })).toBeInTheDocument();
    expect(document.getElementById("architecture-map")).toHaveAttribute("data-layout", "stacked");
  });

  it("explains an authorization failure and can continue in demo mode", async () => {
    const user = userEvent.setup();
    signIn(ADMIN);
    stubFetch({}, 403);
    renderArchitecture();
    expect(await screen.findByRole("alert")).toHaveTextContent("cannot read architecture status");
    await user.click(screen.getByRole("button", { name: "Continue in demo mode" }));
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Customers/ })).toBeInTheDocument();
  });

  it("falls back to the simulated map when the gateway is unreachable", async () => {
    signIn(ADMIN);
    stubFetchOffline();
    renderArchitecture();
    expect(await screen.findByText(/were not reachable/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Kubernetes/ })).toBeInTheDocument();
  });
});
