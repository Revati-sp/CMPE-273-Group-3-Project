import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import { ROUTES } from "./navigation/routes";
import { renderApp, signInDemo, stubFetchOffline } from "./test/render";
import { setViewport } from "./test/setup";

describe("application shell and navigation", () => {
  beforeEach(() => {
    stubFetchOffline();
    signInDemo();
  });

  it("lists every route in the sidebar and opens the overview first", async () => {
    renderApp("/");
    expect(await screen.findByRole("heading", { level: 1, name: /Welcome, Dana/ })).toBeInTheDocument();
    const nav = screen.getByRole("navigation", { name: "Main navigation" });
    for (const route of ROUTES) expect(within(nav).getByRole("link", { name: new RegExp(route.label) })).toHaveAttribute("href", route.path);
    expect(within(nav).getByRole("link", { name: /Overview/ })).toHaveAttribute("aria-current", "page");
  });

  it("navigates between pages and updates the title and breadcrumbs", async () => {
    const user = userEvent.setup();
    renderApp("/overview");
    const nav = screen.getByRole("navigation", { name: "Main navigation" });
    await user.click(within(nav).getByRole("link", { name: /Agent routing/ }));
    expect(screen.getByRole("heading", { level: 1, name: "Agent routing" })).toBeInTheDocument();
    const crumbs = screen.getByRole("navigation", { name: "Breadcrumb" });
    expect(within(crumbs).getByText("Agents")).toBeInTheDocument();
    expect(within(crumbs).getByText("Agent routing")).toHaveAttribute("aria-current", "page");
    expect(within(nav).getByRole("link", { name: /Agent routing/ })).toHaveAttribute("aria-current", "page");
    expect(document.title).toBe("Agent routing · EngageHub");
  });

  it("shows a clear placeholder for pages that another branch will build", () => {
    renderApp("/session-recovery");
    expect(screen.getByRole("heading", { level: 1, name: "Session recovery" })).toBeInTheDocument();
    expect(screen.getByText(/will be added by another component branch/)).toBeInTheDocument();
    expect(screen.getByText("Coming in a later branch")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /Reply stream replay demo/ })).toHaveAttribute("href", "/classic/replay-demo");
  });

  it("shows a not-found page for unknown addresses", () => {
    renderApp("/no-such-page");
    expect(screen.getByRole("heading", { level: 1, name: "Page not found" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Go to the overview" })).toHaveAttribute("href", "/overview");
  });

  it("shows tenant, notifications, user and the live connection in the top bar", async () => {
    const user = userEvent.setup();
    renderApp("/overview");
    expect(screen.getByRole("combobox", { name: "Tenant" })).toHaveValue("acme");
    expect(screen.getByText("Not connected")).toBeInTheDocument();
    expect(screen.getByText("Dana Whitfield")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Notifications, 2 unread/ }));
    expect(screen.getByRole("region", { name: "Notifications" })).toHaveTextContent("Welcome to the EngageHub demo");
  });

  it("switches tenant in demo mode", async () => {
    const user = userEvent.setup();
    renderApp("/overview");
    await user.selectOptions(screen.getByRole("combobox", { name: "Tenant" }), "globex");
    expect(screen.getByRole("combobox", { name: "Tenant" })).toHaveValue("globex");
  });
});

describe("responsive navigation", () => {
  beforeEach(() => {
    stubFetchOffline();
    signInDemo();
  });

  it("turns the sidebar into a drawer on narrow screens", async () => {
    const user = userEvent.setup();
    act(() => setViewport(480));
    renderApp("/overview");
    const sidebar = document.getElementById("eh-sidebar")!;
    const menu = screen.getByRole("button", { name: "Open navigation" });
    expect(menu).toHaveAttribute("aria-expanded", "false");
    expect(sidebar).toHaveAttribute("aria-hidden", "true");
    expect(sidebar).toHaveAttribute("inert");

    await user.click(menu);
    expect(menu).toHaveAttribute("aria-expanded", "true");
    expect(sidebar).not.toHaveAttribute("aria-hidden");
    expect(sidebar).not.toHaveAttribute("inert");

    await user.click(within(sidebar).getByRole("link", { name: /Analytics/ }));
    expect(screen.getByRole("heading", { level: 1, name: "Analytics" })).toBeInTheDocument();
    await waitFor(() => expect(sidebar).toHaveAttribute("aria-hidden", "true"));
  });

  it("closes the drawer with Escape and its close button", async () => {
    const user = userEvent.setup();
    act(() => setViewport(480));
    renderApp("/overview");
    await user.click(screen.getByRole("button", { name: "Open navigation" }));
    await user.keyboard("{Escape}");
    expect(screen.getByRole("button", { name: "Open navigation" })).toHaveAttribute("aria-expanded", "false");
    await user.click(screen.getByRole("button", { name: "Open navigation" }));
    await user.click(screen.getByRole("button", { name: "Close navigation" }));
    expect(screen.getByRole("button", { name: "Open navigation" })).toHaveAttribute("aria-expanded", "false");
  });

  it("shows the full sidebar and no menu button on wide screens", () => {
    renderApp("/overview");
    expect(screen.queryByRole("button", { name: "Open navigation" })).not.toBeInTheDocument();
    expect(document.getElementById("eh-sidebar")).not.toHaveAttribute("aria-hidden");
  });
});

describe("sign in", () => {
  it("offers demo mode when the backend is unreachable", async () => {
    const user = userEvent.setup();
    stubFetchOffline();
    renderApp("/overview");
    expect(await screen.findByText("The EngageHub backend is not reachable")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Explore in demo mode" }));
    expect(await screen.findByRole("heading", { level: 1, name: /Welcome, Dana/ })).toBeInTheDocument();
    expect(screen.getByText("Demo mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
  });
});
