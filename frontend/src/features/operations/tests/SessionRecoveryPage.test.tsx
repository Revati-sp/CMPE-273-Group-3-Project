import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { SessionRecoveryPage } from "../pages/SessionRecovery";

const ADMIN: Session = {
  token: "jwt-admin",
  user: { id: "admin-acme", tenant_id: "acme", email: "admin@acme.example", name: "Avery Quinn", role: "admin" },
};

function renderRecovery() {
  return renderWithProviders(<SessionRecoveryPage />, "/session-recovery");
}

async function readyDemo() {
  expect(await screen.findByRole("heading", { level: 1, name: "Zero-Loss Live-Chat Migration" })).toBeInTheDocument();
  expect(screen.getByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
  expect(screen.getByText(/Simulation Mode/)).toBeInTheDocument();
  expect(screen.getAllByText(/Kubernetes was not asked to stop a pod/).length).toBeGreaterThan(0);
}

describe("session recovery demonstration", () => {
  beforeEach(() => {
    signInDemo();
  });

  it("shows the recovery timeline and demo label before anything is started", async () => {
    renderRecovery();
    await readyDemo();
    const timeline = screen.getByRole("list", { name: "Recovery timeline" });
    expect(within(timeline).getByText("Customer connected to Chat Service Pod 1")).toBeInTheDocument();
    expect(within(timeline).getByText("Session state saved in Redis")).toBeInTheDocument();
    expect(within(timeline).getByText("Message saved in PostgreSQL")).toBeInTheDocument();
    expect(within(timeline).getByText("Chat Service Pod 1 fails")).toBeInTheDocument();
    expect(within(timeline).getByText("Customer reconnects")).toBeInTheDocument();
    expect(within(timeline).getByText("Pod 2 claims the session")).toBeInTheDocument();
    expect(within(timeline).getByText("Missing messages are replayed")).toBeInTheDocument();
    expect(within(timeline).getByText("Duplicate messages are prevented")).toBeInTheDocument();
    expect(within(timeline).getByText("Conversation continues")).toBeInTheDocument();
    expect(within(timeline).queryByRole("listitem", { current: "step" })).not.toBeInTheDocument();
    expect(screen.getByLabelText("Recovery activity")).toHaveTextContent("No recovery events yet");
  });

  it("walks failure, handover, replay and completion, then resets", async () => {
    const user = userEvent.setup();
    renderRecovery();
    await readyDemo();

    await user.click(screen.getByRole("button", { name: "Start recovery demo" }));
    const connected = screen.getByRole("listitem", { current: "step" });
    expect(connected).toHaveTextContent("Message saved in PostgreSQL");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("chat-service-7c4b9d8f-pod1");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("Connected");

    await user.click(screen.getByRole("button", { name: "Simulate Chat Service Failure" }));
    const failed = screen.getByRole("listitem", { current: "step" });
    expect(failed).toHaveTextContent("Chat Service Pod 1 fails");
    expect(failed).toHaveTextContent("Kubernetes was not asked to stop a pod");
    expect(screen.getByLabelText("Recovery activity")).toHaveTextContent("WebSocket disconnected");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("Disconnected");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("Expired");

    await user.click(screen.getByRole("button", { name: "Reconnect customer" }));
    expect(screen.getByRole("listitem", { current: "step" })).toHaveTextContent("Pod 2 claims the session");
    const activity = screen.getByLabelText("Recovery activity");
    expect(activity).toHaveTextContent("Session ownership check started");
    expect(activity).toHaveTextContent("Old lease expired");
    expect(activity).toHaveTextContent("Handover started");
    expect(activity).toHaveTextContent("New owner selected");
    expect(activity).toHaveTextContent("Session snapshot restored");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("chat-service-6a1e2c0b-pod2");

    await user.click(screen.getByRole("button", { name: "Replay messages" }));
    expect(screen.getByRole("listitem", { current: "step" })).toHaveTextContent("Conversation continues");
    expect(activity).toHaveTextContent("Replay started");
    expect(activity).toHaveTextContent("Sequence 21 replayed");
    expect(activity).toHaveTextContent("Sequence 22 replayed");
    expect(activity).toHaveTextContent("Duplicate event ignored");
    expect(activity).toHaveTextContent("Recovery completed");
    expect(screen.getByRole("region", { name: "Session facts" })).toHaveTextContent("1.8 s");

    await user.click(screen.getByRole("button", { name: "Reset recovery demo" }));
    expect(screen.queryByRole("listitem", { current: "step" })).not.toBeInTheDocument();
    expect(screen.queryByText("Recovery completed")).not.toBeInTheDocument();
    expect(screen.getByLabelText("Recovery activity")).toHaveTextContent("No recovery events yet");
    expect(screen.getByRole("button", { name: "Simulate Chat Service Failure" })).toBeDisabled();
  });
});

describe("session recovery API handling", () => {
  it("shows a loading state while session status is loading", () => {
    signIn(ADMIN);
    globalThis.fetch = (() => new Promise(() => undefined)) as typeof fetch;
    renderRecovery();
    expect(screen.getByText("Loading session recovery…")).toBeInTheDocument();
  });

  it("explains an authorization failure and can continue in simulation mode", async () => {
    const user = userEvent.setup();
    signIn(ADMIN);
    stubFetch({}, 403);
    renderRecovery();
    expect(await screen.findByRole("alert")).toHaveTextContent("cannot read session recovery status");
    await user.click(screen.getByRole("button", { name: "Continue in simulation mode" }));
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Start recovery demo" })).toBeInTheDocument();
  });

  it("labels simulation mode when the session API is unreachable", async () => {
    signIn(ADMIN);
    stubFetchOffline();
    renderRecovery();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/was not reachable/)).toBeInTheDocument();
    expect(screen.getAllByText(/Kubernetes was not asked to stop a pod/).length).toBeGreaterThan(0);
  });

  it("shows a live session card without claiming the failure happened in Kubernetes", async () => {
    signIn(ADMIN);
    stubFetch({
      "session/conversations": [{ id: "conv-live-9", tenant_id: "acme", status: "open" }],
      "chat/live/acme/conv-live-9/status": {
        conversation_id: "conv-live-9",
        tenant_id: "acme",
        served_by: "chat-service-pod-a",
        redis_available: true,
        owner: { pod: "chat-service-pod-a", generation: 3, lease_live: true },
        cursor: { last_acknowledged_sequence: 20 },
        head_sequence: 22,
        replay_store: { events: 22 },
        handover_history: [],
      },
    });
    renderRecovery();
    expect(await screen.findByText("Simulation Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getAllByText(/Kubernetes was not asked to stop a pod/).length).toBeGreaterThan(0);
    const live = screen.getByRole("region", { name: "Live session from Chat Service" });
    expect(live).toHaveTextContent("conv-live-9");
    expect(live).toHaveTextContent("chat-service-pod-a");
    expect(live).toHaveTextContent("Active");
    expect(screen.queryByText("Demo Mode", { selector: ".eh-alert__title" })).not.toBeInTheDocument();
  });
});
