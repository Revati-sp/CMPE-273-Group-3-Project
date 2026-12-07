# EngageHub frontend

This document describes the frontend's design system, application shell, routes, WebSocket behaviour and customer chat. It is for anyone adding pages to the app.

The frontend is React 18 with TypeScript, built by Vite, in `frontend/`. Routing uses React Router 6. Tests use Vitest, jsdom and Testing Library, and linting uses ESLint 9 (flat config).

```bash
cd frontend
npm install
npm run dev          # http://localhost:5173, proxies /api and /ws to the gateway (VITE_GATEWAY, default http://localhost:18080)
npm test             # unit and component tests
npm run lint         # ESLint
npm run typecheck    # tsc --noEmit
npm run build        # type check, then production build into dist/
```

In Docker Compose the built app is served by the `frontend` container behind the gateway at http://localhost:18080.

## Directory layout

```text
src/
  App.tsx                 providers, router, and the route table built from navigation/routes.ts
  navigation/routes.ts    every page: path, label, icon, section, description, available or planned
  pages/                  page components (registry.tsx maps available routes to components)
  features/<area>/        one folder per feature area; customer-chat/ is the first
  components/
    layout/               AppShell, Sidebar, TopBar, Logo, TenantSelector, NotificationBell, UserMenu, Breadcrumbs, PageHeader
    ui/                   Button, IconButton, Card, Table, Modal, Toast, TextField, SelectField, Alert
    status/               StatusBadge, ConnectionIndicator
    common/               EmptyState, LoadingState, ErrorState, PlaceholderPage
    icons/                Icon (inline SVG set)
  hooks/                  useLiveChat, useMediaQuery/useIsMobile, useDocumentTitle, useNotifications
  auth/                   AuthProvider: real sign-in, or demo mode
  context/                ConnectionStatus: the top bar's live-connection indicator
  chat/live/              LiveChatClient (live-chat protocol), DemoChatServer (demo mode), types
  types/                  shared types (connection states)
  styles/                 design tokens and design-system CSS
  test/                   test setup, render helpers, a scripted fake live-chat server
  views/, chat/, replay/  screens and clients from before the shell (see "Classic screens")
```

## Design system

### Tokens (`src/styles/tokens.css`)

| Token | Value | Use |
|---|---|---|
| `--eh-teal-700` | #0F766E (deep teal blue) | Primary buttons, the active navigation item, your own messages |
| `--eh-teal-500` | #14B8A6 (light teal) | Accents, the focus ring, progress |
| `--eh-teal-100` | #CCFBF1 | Info backgrounds, avatars, system messages |
| `--eh-cream` | #FFFDF7 (soft cream) | Page background |
| `--eh-white` | #FFFEFA (warm white) | Cards, panels, the top bar |
| `--eh-navy` | #12343B (dark navy) | Text, the sidebar |
| `--eh-slate` | #64748B | Secondary text |
| `--eh-success`, `--eh-warning`, `--eh-danger`, `--eh-info`, `--eh-neutral`, `--eh-demo` (+ `-bg`) | | Badges, alerts and toasts. Each pair passes WCAG AA |
| `--eh-radius-sm` / `--eh-radius` / `--eh-radius-lg` | 8 / 12 / 18 px | Controls / cards / dialogs |
| `--eh-shadow-sm` / `--eh-shadow` / `--eh-shadow-lg` | | Subtle depth, from low to high |
| `--eh-space-1` … `--eh-space-7` | 4, 8, 12, 16, 24, 32, 48 px | Spacing scale |
| `--eh-font` / `--eh-font-mono` | Inter or the system UI font / a monospace font | Text / IDs, sequence numbers, pod names |

All design-system classes and variables are prefixed `eh-`. The screens from before the shell keep their own `src/styles.css`, and the two never collide.

### Accessibility

- **Keyboard and focus:** every control is a real `<button>`, link or labelled form field. A teal focus ring marks keyboard focus, and a "Skip to content" link leads into `<main>`.
- **Colour is never the only signal:** badges always have text, and delivery states have both an icon and a label.
- **Dialogs:** `Modal` is `role="dialog"` with `aria-modal`. It traps Tab, closes on Escape and returns focus to the button that opened it.
- **Live regions:** the message list is a polite live region (`role="log"`). Toasts and connection changes are announced politely, and danger alerts use `role="alert"`.
- **Mobile drawer:** on narrow screens the sidebar is `inert` and `aria-hidden` while closed. The menu button has `aria-expanded` and `aria-controls`.
- **Reduced motion:** `prefers-reduced-motion` turns animations off.

### Responsive layout

At 960 px and below, the sidebar becomes a drawer opened from the top bar's menu button. It closes on navigation, on Escape, from its close button and from the backdrop. The customer chat's side panels move below the conversation at 1200 px, and the header facts stack at 640 px.

## Shared components

| Component | Import | Notes |
|---|---|---|
| `AppShell` | `components/layout` | Sidebar, top bar and `<Outlet/>`. Used once, in `App.tsx` |
| `PageHeader` | `components/layout` | Breadcrumbs, `<h1>` and description, taken from the current route unless given; also sets the tab title. **Every page starts with one** |
| `Breadcrumbs` | `components/layout` | `items: {label, to?}[]`; the last item is the current page |
| `TenantSelector`, `NotificationBell`, `UserMenu`, `Logo` | `components/layout` | Top bar parts |
| `Button`, `IconButton` | `components/ui` | `variant`: primary, secondary, ghost, danger; `size`: md, sm; `icon`; `loading`. `IconButton` requires `label` |
| `Card` | `components/ui` | `title`, `subtitle`, `actions`, `footer`, `flush` (edge-to-edge body), `interactive` |
| `Table` | `components/ui` | `columns`, `rows`, `rowKey`, `caption` (required, hidden by default), `empty` |
| `Modal` | `components/ui` | `open`, `title`, `onClose`, `footer` |
| `ToastProvider` / `useToast()` | `components/ui` | `notify({title, description, tone, durationMs})` |
| `TextField`, `SelectField` | `components/ui` | Labelled inputs with an optional hint |
| `Alert` | `components/ui` | `tone`: info, success, warning, danger, demo |
| `StatusBadge` | `components/status` | `tone`, `dot`, `pulse` |
| `ConnectionIndicator` | `components/status` | One of the connection states, with an optional pod and a demo badge |
| `EmptyState`, `LoadingState`, `ErrorState` | `components/common` | Nothing yet / loading (`lines` adds skeleton bars) / failed (`onRetry`) |
| `PlaceholderPage` | `components/common` | Used automatically for planned routes |
| `useLiveChat` | `hooks/useLiveChat` | A live conversation for any page; `endpoint: "agent"` for the agent side |
| `usePublishConnection` | `context/ConnectionStatus` | Show your page's connection state in the top bar while it is mounted |
| `useIsMobile`, `useMediaQuery` | `hooks/useMediaQuery` | The 960 px breakpoint used by the layout |

Example page:

```tsx
import { PageHeader } from "../../components/layout/PageHeader";
import { Card } from "../../components/ui/Card";
import { EmptyState } from "../../components/common/States";

export function HumanAgentPage() {
  return (
    <>
      <PageHeader />
      <Card title="Queue" subtitle="Waiting for a person">
        <EmptyState title="Nobody is waiting">New conversations appear here.</EmptyState>
      </Card>
    </>
  );
}
```

## Routes

| Path | Page | Status |
|---|---|---|
| `/overview` | Overview: each area, its availability, and your session | Available |
| `/customer-chat` | Customer chat (below) | Available |
| `/agent-routing` | Virtual-agent routing dashboard ([frontend-agent-console.md](frontend-agent-console.md)) | Available |
| `/human-agent` | Human-agent escalation console ([frontend-agent-console.md](frontend-agent-console.md)) | Available |
| `/operations` | Operations dashboard ([frontend-operations-recovery.md](frontend-operations-recovery.md)) | Available |
| `/session-recovery` | Session recovery walkthrough ([frontend-operations-recovery.md](frontend-operations-recovery.md)) | Available |
| `/architecture` | Architecture map ([frontend-architecture-analytics.md](frontend-architecture-analytics.md)) | Available |
| `/analytics` | Analytics dashboard ([frontend-architecture-analytics.md](frontend-architecture-analytics.md)) | Available |
| `/demo` | Demo control center ([frontend-architecture-analytics.md](frontend-architecture-analytics.md)) | Available |
| `/classic/support`, `/classic/replay-demo`, `/classic/agent`, `/classic/admin` | The screens from before the shell, unchanged | Real backend only |
| `/` | Chooses a site: the customer, human-agent and supervisor sites ([support-portals.md](support-portals.md)) | |
| `/customer`, `/human-agent/login`, `/human-agent/dashboard`, `/supervisor/…` | The three role-based sites, each with its own sign-in and session ([support-portals.md](support-portals.md)) | Real backend (customer chat also has demo mode) |
| anything else | Not found | |

Signed-out visitors of the platform console see its sign-in screen at any console path. Each role-based site has its own sign-in page.

### Adding a page

1. Build it under `src/features/<area>/` from the shared components, starting with `<PageHeader />`.
2. Register the component in `src/pages/registry.tsx` (`"/human-agent": HumanAgentPage`).
3. In `src/navigation/routes.ts`, set the route's `status` to `"available"`. The sidebar, breadcrumbs, title and router follow automatically.

A new area works the same way: add a route object, and it appears in the sidebar as "Soon" with a placeholder until step 2.

## Authentication and modes

`AuthProvider` (`src/auth/AuthContext.tsx`) keeps the session in `sessionStorage`, as the app did before.

- **Sign-in service (Docker Compose):** the sign-in pages send the browser to Keycloak with Authorization Code and PKCE (`src/auth/oidc.ts`). The password is typed on Keycloak's page, not in EngageHub. The access token is what API calls and the WebSocket's first frame send. Demo accounts are listed so the email can be pre-filled; the password on that page is `engagehub-demo`. Signing out also ends the Keycloak session. A build with `VITE_OIDC_AUTHORITY` unset does not do this.
- **Password form:** used when no sign-in service is configured (the Kubernetes image, and `npm run dev` unless you set `VITE_OIDC_AUTHORITY=http://localhost:18081/realms/engagehub`). It posts to `POST /api/auth/login` (or register). That API stays available either way, which is how scripts and tests sign in. Accounts created there, or by a supervisor, are not copied into Keycloak.
- **Demo mode:** "Explore in demo mode" signs in a fictional customer (Dana Whitfield) without a backend. The sign-in screen offers it prominently when it cannot reach the gateway. In demo mode:
  - the overview, sidebar, user menu and chat say "demo"
  - notifications, orders and products are sample data, labelled as such
  - the classic screens explain that they need the backend
  - switching tenant is immediate

  With a real account, switching tenant asks for confirmation and signs out, because a user belongs to one tenant.

## WebSocket behaviour (customer chat)

The page uses the live-chat protocol at `/ws/customer/{tenant_id}/{conversation_id}` ([chat-websocket-protocol.md](chat-websocket-protocol.md)), through `LiveChatClient` (`src/chat/live/LiveChatClient.ts`). The older clients in `src/chat` (`/ws`) and `src/replay` (`/ws/customer/{conversation_id}`) speak other protocols and are still used by the classic screens.

| Situation | What the client does | What the user sees |
|---|---|---|
| Page opens | New conversation: `connect`. Existing conversation in this tab: `reconnect` with `last_seen_sequence: 0`, which loads the history | Connecting, then Connected; history marked Replayed |
| You send | Adds a `client_message_id`, shows the message at once, and sends it if connected (otherwise queues it) | Sent (or Waiting for connection), with `#—` |
| `delivered` | Records the sequence number | Delivered, `#n` |
| Message from anyone | Kept by message ID and ordered by sequence number; the client acknowledges the highest sequence it holds in order | The message, with its sequence and time |
| `acknowledged` (recorded) | Marks messages up to that sequence | Acknowledged; Last acknowledged in the session panel |
| Repeated message or `duplicate: true` | Dropped and counted | "Duplicate prevented" toast; Duplicates prevented count |
| Connection drops | Reconnects with backoff (0.5 s doubling, up to 15 s, with jitter, 8 attempts). Sends `reconnect` with the last sequence held, then resends unsent messages with the same IDs | Reconnecting (attempt n) → Recovering session → Replay in progress → Session recovered, with the counts |
| Accepted by a different pod | Records the previous pod | "Session moved to another pod"; both pods in the panel |
| `ownership_busy` | Waits `retry_after_ms`, then retries | Recovering session: waiting for the old pod's lease |
| `server_draining`, `stale_owner`, reconnect `required` | Reconnects at once | Recovering, then Recovered |
| `incomplete` | Retries shortly | Recovery failed (history unavailable), then a retry |
| Close 4401 / 4403 / 4404 / 4409 | Stops and explains | Disconnected or Recovery failed, with the reason and a button to try again |
| Refused message (for example `conversation_resolved`) | Marks that message | "Not sent: …" under the message |
| No pong for 20 s | Treats the socket as half-open and reconnects | Reconnecting |

The session version (the owner generation) comes from `GET /api/chat/live/{tenant}/{conversation}/status` after each synchronisation. The Disconnect, Connect and Reconnect buttons drive the same client.

## Customer chat demo flow

1. Sign in as `dana@acme.example` (or choose demo mode) and open **Customer chat**. The header shows the customer, tenant, conversation ID, current agent, status and the connection with its Chat Service pod.
2. Click **Where is my order?** The message appears as Sent `#—`, then Delivered `#2`, then Acknowledged. The assistant replies; a typing indicator shows first.
3. Click **Reconnect**. The banner goes through Recovering session and Replay in progress to Session recovered, and the panel counts what was replayed and how many duplicates were dropped.
4. Click **Escalate to a human** (it sends "I want to speak to a human."). The status changes to Waiting for an agent, then With a support agent, and the current agent is named.
5. **Real backend:** stop the pod that owns the conversation (`scripts/chaos/live_chat_failover.py`, or `docker pause` on that container) and watch the client recover on another pod.
   **Demo mode:** use **Demo controls → Simulate a Chat Service pod failure**: the connection drops, a message arrives while you are away, the next pod reports `ownership_busy` once, then claims the session and replays the message. **Deliver the last message twice** shows duplicate prevention.

## Real backend versus demo mode

| | Real backend | Demo mode |
|---|---|---|
| Sign in | Keycloak, or the password form when no sign-in service is configured | A fictional customer; no network |
| Chat connection | WebSocket to Chat Service through the gateway | The same `LiveChatClient` against `DemoChatServer` in the browser |
| Replies, sequence numbers, pods, session version | From EngageHub | Simulated: canned replies, `demo-chat-pod-a/b/c` |
| Labelling | Nothing extra | Demo banners, "Simulated" on every message, "Sample data" on orders and products |
| Failures | Real ones, or the chaos scripts | Demo controls |
| When the backend is down | The page says Chat Service is not reachable and offers demo mode. It never switches on its own | |

## Classic screens

The support chat, reply-stream replay demo, agent console and administration screens that existed before the shell are unchanged in `src/views/`. They are reachable under `/classic/*` and linked from the placeholders that will replace them. They need the real backend.

## Tests

`npm test` runs the following:
- `src/auth/oidc.test.tsx`: PKCE, the authorization URL, callback state and role handling, and the sign-in page hiding its password form
- `src/App.test.tsx`: navigation, breadcrumbs, placeholders, not found, top bar, tenant switch, responsive drawer, and the sign-in demo mode
- `src/features/customer-chat/CustomerChatPage.test.tsx`: the chat against a scripted fake server (`src/test/fakeLiveServer.ts`), covering rendering, sending, sequence numbers, delivery states, reconnect and replay, recovery states, duplicate prevention, errors, and demo mode
- `src/chat/live/*.test.ts`: the client protocol, and the client against the demo server
- the earlier `ChatConnection` and `ReplayClient` tests
