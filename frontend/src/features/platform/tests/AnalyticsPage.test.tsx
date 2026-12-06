import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { AnalyticsPage } from "../pages/Analytics";

const ADMIN: Session = {
  token: "jwt-admin",
  user: { id: "admin-acme", tenant_id: "acme", email: "admin@acme.example", name: "Avery Quinn", role: "admin" },
};

function renderAnalytics() {
  return renderWithProviders(<AnalyticsPage />, "/analytics");
}

describe("analytics dashboard", () => {
  it("labels demo data and simulated data, and filters by agent", async () => {
    const user = userEvent.setup();
    signInDemo();
    renderAnalytics();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getAllByText("Demo data").length).toBeGreaterThan(0);
    expect(screen.getAllByText("Simulated data").length).toBeGreaterThan(0);
    expect(screen.getByRole("heading", { name: "Conversations per minute" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Messages processed" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "P95 response time" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Customer satisfaction" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Dead-letter messages" })).toBeInTheDocument();

    await user.selectOptions(screen.getByRole("combobox", { name: "Agent type" }), "order_tracking");
    const agents = document.getElementById("panel-by-agent");
    expect(agents).toHaveTextContent("Order Tracking");
    expect(agents).toHaveTextContent("40");
    expect(agents).not.toHaveTextContent("Product Advisor");

    await user.selectOptions(screen.getByRole("combobox", { name: "Event type" }), "customer_message");
    expect(document.getElementById("panel-by-event")).toHaveTextContent("customer message");
    await user.selectOptions(screen.getByRole("combobox", { name: "Time range" }), "7d");
    expect(screen.getByRole("combobox", { name: "Time range" })).toHaveValue("7d");
  });

  it("shows an empty state when the filter has no analytics", async () => {
    const user = userEvent.setup();
    signInDemo();
    renderAnalytics();
    await screen.findByRole("heading", { name: "Messages processed" });
    await user.selectOptions(screen.getByRole("combobox", { name: "Service" }), "audit");
    expect(screen.getByRole("heading", { name: "Nothing matches these filters" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Messages processed" })).not.toBeInTheDocument();

    await user.selectOptions(screen.getByRole("combobox", { name: "Service" }), "all");
    await user.selectOptions(screen.getByRole("combobox", { name: "Tenant" }), "globex");
    expect(screen.getByRole("heading", { name: "Nothing matches these filters" })).toBeInTheDocument();
  });

  it("uses live overview totals and leaves missing series unavailable", async () => {
    signIn(ADMIN);
    stubFetch({
      "analytics/analytics/overview": {
        tenant_id: "acme",
        messages_total: 99,
        messages_replayed: 7,
        session_migrations: 2,
        escalations: 1,
        average_human_wait_seconds: 8,
        average_rating: 4.5,
        ratings_count: 2,
        routed_to_agent: { order_tracking: 5 },
        messages_per_day: { "2026-12-06": 99 },
        messages_by_type: { customer_message: 40 },
      },
      "orchestrator/agents/availability": { order_tracking: { live_workers: 3 } },
    });
    renderAnalytics();
    expect(await screen.findByText("Live backend data", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(document.getElementById("panel-messages")).toHaveTextContent("99");
    expect(document.getElementById("panel-messages")).toHaveTextContent("Live backend data");
    expect(document.getElementById("panel-p95")).toHaveTextContent("Not available");
    expect(document.getElementById("panel-duplicates")).toHaveTextContent("Not available");
    expect(document.getElementById("panel-dead-letters")).toHaveTextContent("Not available");
    expect(document.getElementById("panel-workers")).toHaveTextContent("3");
    expect(screen.getByRole("combobox", { name: "Tenant" })).toHaveValue("acme");
  });

  it("explains an authorization failure and can continue in demo mode", async () => {
    const user = userEvent.setup();
    signIn(ADMIN);
    stubFetch({}, 403);
    renderAnalytics();
    expect(await screen.findByRole("alert")).toHaveTextContent("cannot read analytics");
    await user.click(screen.getByRole("button", { name: "Continue in demo mode" }));
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
  });

  it("falls back to demo data when analytics is unreachable", async () => {
    signIn(ADMIN);
    stubFetchOffline();
    renderAnalytics();
    expect(await screen.findByText(/was not reachable/)).toBeInTheDocument();
    expect(screen.getAllByText("Demo data").length).toBeGreaterThan(0);
  });
});
