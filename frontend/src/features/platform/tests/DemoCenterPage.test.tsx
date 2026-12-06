import { fireEvent, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { renderWithProviders, signInDemo } from "../../../test/render";
import { DemoCenterPage } from "../pages/DemoCenter";

function renderDemo(stepMs = 0) {
  return renderWithProviders(<DemoCenterPage stepMs={stepMs} />, "/demo");
}

function latest() {
  return screen.getByRole("region", { name: "Latest result" });
}

describe("demo control center", () => {
  it("labels simulation mode and records each action", async () => {
    const user = userEvent.setup();
    signInDemo();
    renderDemo();
    expect(screen.getByText("Simulation Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/Kubernetes was not asked to stop a pod/)).toBeInTheDocument();
    expect(screen.getByText("No demo actions yet.")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Start demo conversation" }));
    expect(latest()).toHaveTextContent("conv-1042");
    expect(latest()).toHaveTextContent("Chat Service");
    expect(latest()).toHaveTextContent("Simulated");

    await user.click(screen.getByRole("button", { name: "Send order question" }));
    expect(latest()).toHaveTextContent("Order Tracking");
    await user.click(screen.getByRole("button", { name: "Send product question" }));
    expect(latest()).toHaveTextContent("Product Advisor");
    await user.click(screen.getByRole("button", { name: "Send return question" }));
    expect(latest()).toHaveTextContent("Returns and Refunds");
    await user.click(screen.getByRole("button", { name: "Trigger human escalation" }));
    expect(latest()).toHaveTextContent("Human-Agent Queue");
    await user.click(screen.getByRole("button", { name: "Show Kafka event" }));
    expect(latest()).toHaveTextContent("chat.messages");
    await user.click(screen.getByRole("button", { name: "Show Redis session state" }));
    expect(latest()).toHaveTextContent("generation 5");
    await user.click(screen.getByRole("button", { name: "Show PostgreSQL message sequence" }));
    expect(latest()).toHaveTextContent("sequence 22");

    const timeline = screen.getByRole("list", { name: "Demo timeline" });
    expect(timeline).toHaveTextContent("Start demo conversation");
    expect(timeline).toHaveTextContent("Show PostgreSQL message sequence");
  });

  it("marks a simulated failure and clears it on reset", async () => {
    const user = userEvent.setup();
    signInDemo();
    renderDemo();
    await user.click(screen.getByRole("button", { name: "Simulate service failure" }));
    expect(screen.getByRole("alert")).toHaveTextContent("Chat Service failed");
    expect(screen.getByRole("alert")).toHaveTextContent("Kubernetes was not asked to stop a pod");
    expect(screen.getByRole("list", { name: "Demo timeline" })).toHaveTextContent("Simulate service failure");

    await user.click(screen.getByRole("button", { name: "Reconnect customer" }));
    expect(latest()).toHaveTextContent("Pod 2");
    await user.click(screen.getByRole("button", { name: "Replay missed messages" }));
    expect(latest()).toHaveTextContent("Sequences 21 and 22");

    await user.click(screen.getByRole("button", { name: "Reset demo" }));
    expect(screen.getByText("No demo actions yet.")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.queryByText(/conv-1042/)).not.toBeInTheDocument();
  });

  it("shows a loading state while an action is running", async () => {
    signInDemo();
    renderDemo(40);
    fireEvent.click(screen.getByRole("button", { name: "Start demo conversation" }));
    expect(screen.getByText("Running Start demo conversation…")).toBeInTheDocument();
    await waitFor(() => {
      expect(latest()).toHaveTextContent("conv-1042");
    });
    expect(screen.queryByText("Running Start demo conversation…")).not.toBeInTheDocument();
  });
});

