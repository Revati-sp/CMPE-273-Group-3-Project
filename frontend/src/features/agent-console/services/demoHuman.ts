/**
 * Sample human-agent queue used when the human-agent service is not called.
 * Acme's offered conversation uses the order-tracking handoff this page demonstrates.
 */
import type { ConversationDetail, HumanBoard, InternalNote, QueueEntry } from "../types";

const ORDER_HANDOFF = "The customer attempted to track an order, but the order service could not confirm the delivery date. The customer requested human assistance.";

function ago(minutes: number): string {
  return new Date(Date.now() - minutes * 60_000).toISOString();
}

function entry(partial: QueueEntry): QueueEntry {
  return partial;
}

const ACME_DETAILS: Record<string, ConversationDetail> = {
  "conv-1042": {
    customerName: "Priya Shah",
    tier: "standard",
    language: "en",
    summary: ORDER_HANDOFF,
    messages: [
      { id: "m1", sender: "Priya Shah", senderType: "customer", text: "Where is order ORD-1042? The delivery date was never confirmed." },
      { id: "m2", sender: "Order Tracking", senderType: "virtual_agent", text: "Order ORD-1042 is in transit, but the order service did not return a delivery date." },
      { id: "m3", sender: "Priya Shah", senderType: "customer", text: "I want to speak to a human." },
    ],
    orders: [
      { id: "ORD-1042", status: "in_transit", total: 189, payment_status: "paid", estimated_delivery: null, items: [{ name: "Summit Tent", qty: 1 }] },
    ],
    products: [{ name: "Summit Tent", detail: "ORD-1042 · $189.00 · delivery date unconfirmed" }],
  },
  "conv-bill-220": {
    customerName: "Jordan Lee",
    tier: "vip",
    language: "en",
    summary: "Jordan was charged twice for ORD-2201 and asked billing to reverse the second payment.",
    messages: [
      { id: "b1", sender: "Jordan Lee", senderType: "customer", text: "You charged my card twice for ORD-2201." },
      { id: "b2", sender: "Billing", senderType: "virtual_agent", text: "Disputed charges need a billing specialist. I am connecting you with one." },
    ],
    orders: [{ id: "ORD-2201", status: "delivered", total: 86.4, payment_status: "paid", items: [{ name: "Trail Lamp", qty: 2 }] }],
    products: [{ name: "Trail Lamp", detail: "ORD-2201 · quantity 2" }],
  },
  "conv-tech-18": {
    customerName: "Sam Okonkwo",
    tier: "standard",
    language: "en",
    summary: "Sam's headlamp will not hold a charge. The troubleshooting guide did not fix it.",
    messages: [
      { id: "t1", sender: "Sam Okonkwo", senderType: "customer", text: "My headlamp will not turn on after a full charge." },
      { id: "t2", sender: "Technical Support", senderType: "virtual_agent", text: "The guide did not fix it, so I am bringing in a specialist." },
    ],
    orders: [{ id: "ORD-1888", status: "delivered", total: 42, payment_status: "paid", items: [{ name: "Ridge Headlamp", qty: 1 }] }],
    products: [{ name: "Ridge Headlamp", detail: "ORD-1888 · delivered" }],
  },
  "conv-ret-77": {
    customerName: "Maya Chen",
    tier: "standard",
    language: "en",
    summary: "Maya wants to return a delivered jacket. The refund is above the virtual agent's approval limit.",
    messages: [
      { id: "r1", sender: "Maya Chen", senderType: "customer", text: "I need to return the Alpine Jacket from ORD-1077." },
      { id: "r2", sender: "Returns and Refunds", senderType: "virtual_agent", text: "Refunds above $500 need a person to approve them." },
    ],
    orders: [{ id: "ORD-1077", status: "delivered", total: 640, payment_status: "paid", items: [{ name: "Alpine Jacket", qty: 1 }] }],
    products: [{ name: "Alpine Jacket", detail: "ORD-1077 · $640.00 · above the $500 approval limit" }],
  },
};

const GLOBEX_DETAILS: Record<string, ConversationDetail> = {
  "conv-gx-14": {
    customerName: "Noah Patel",
    tier: "standard",
    language: "en",
    summary: "Noah's laptop order shipped without a tracking number, and he asked for a person to check the warehouse scan.",
    messages: [
      { id: "g1", sender: "Noah Patel", senderType: "customer", text: "ORD-5014 shipped with no tracking number." },
      { id: "g2", sender: "Order Tracking", senderType: "virtual_agent", text: "I can see the order, but there is no tracking number on file." },
    ],
    orders: [{ id: "ORD-5014", status: "shipped", total: 980, payment_status: "paid", items: [{ name: "Field Laptop 14", qty: 1 }] }],
    products: [{ name: "Field Laptop 14", detail: "ORD-5014 · tracking number missing" }],
  },
  "conv-gx-2": {
    customerName: "Elena Vasquez",
    tier: "vip",
    language: "es",
    summary: "Elena reported a duplicate charge on a speaker order and wants it reversed today.",
    messages: [{ id: "g3", sender: "Elena Vasquez", senderType: "customer", text: "Me cobraron dos veces el pedido ORD-5002." }],
    orders: [{ id: "ORD-5002", status: "delivered", total: 220, payment_status: "paid", items: [{ name: "Studio Speaker", qty: 1 }] }],
    products: [{ name: "Studio Speaker", detail: "ORD-5002" }],
  },
  "conv-gx-9": {
    customerName: "Chris Adeyemi",
    tier: "standard",
    language: "en",
    summary: "Chris cannot pair a headset and the troubleshooting steps did not help.",
    messages: [{ id: "g4", sender: "Chris Adeyemi", senderType: "customer", text: "The headset will not pair after a reset." }],
    orders: [{ id: "ORD-5090", status: "delivered", total: 129, payment_status: "paid", items: [{ name: "Studio Headset", qty: 1 }] }],
    products: [{ name: "Studio Headset", detail: "ORD-5090" }],
  },
};

function notes(author: string, text: string): InternalNote[] {
  return [{ id: "note-1", author, text, created_at: ago(20) }];
}

export function demoHumanBoard(tenantId: string): HumanBoard {
  if (tenantId === "globex") {
    return {
      mode: "demo",
      detail: "Demo Mode. You are viewing Carol Chen's queue at Globex Electronics. Actions update this page only. The human-agent service was not called.",
      me: { id: "agent-globex-carol", name: "Carol Chen", status: "available", languages: ["en"], skills: ["products", "technical", "orders"], max_concurrent: 3, active_conversations: 1 },
      colleagues: [{ id: "agent-globex-dave", name: "Dave Okafor", status: "available", languages: ["en", "es"], skills: ["billing", "returns", "complaints"], max_concurrent: 3, active_conversations: 0 }],
      offers: [entry({ conversation_id: "conv-gx-14", customer_id: "cust-globex-noah", customerName: "Noah Patel", status: "offered", priority: 2, reason: "customer_request", intent: "order", language: "en", sentiment: -0.2, tier: "standard", summary: GLOBEX_DETAILS["conv-gx-14"].summary, handler: "order_tracking", frustrated: false, enqueued_at: ago(3) })],
      waiting: [
        entry({ conversation_id: "conv-gx-2", customer_id: "cust-globex-elena", customerName: "Elena Vasquez", status: "waiting", priority: 3, reason: "billing_dispute", intent: "billing", language: "es", sentiment: -0.7, tier: "vip", summary: GLOBEX_DETAILS["conv-gx-2"].summary, handler: "billing", frustrated: true, position: 1, estimated_wait_seconds: 90, enqueued_at: ago(6) }),
      ],
      assigned: [entry({ conversation_id: "conv-gx-9", customer_id: "cust-globex-chris", customerName: "Chris Adeyemi", status: "assigned", priority: 1, reason: "troubleshooting_exhausted", intent: "technical", language: "en", sentiment: -0.3, tier: "standard", summary: GLOBEX_DETAILS["conv-gx-9"].summary, handler: "technical_support", frustrated: false, enqueued_at: ago(18), assigned_at: ago(8) })],
      resolved: [],
      details: GLOBEX_DETAILS,
      notes: { "conv-gx-9": notes("Carol Chen", "Asked the warehouse to resend the pairing guide.") },
    };
  }

  return {
    mode: "demo",
    detail: "Demo Mode. You are viewing Alice Morgan's queue at Acme Outdoor. Actions update this page only. The human-agent service was not called.",
    me: { id: "agent-acme-alice", name: "Alice Morgan", status: "available", languages: ["en"], skills: ["products", "orders", "returns"], max_concurrent: 3, active_conversations: 1 },
    colleagues: [{ id: "agent-acme-bob", name: "Bob Reyes", status: "available", languages: ["en", "es"], skills: ["billing", "technical", "complaints"], max_concurrent: 3, active_conversations: 2 }],
    offers: [entry({
      conversation_id: "conv-1042",
      customer_id: "cust-acme-priya",
      customerName: "Priya Shah",
      status: "offered",
      priority: 3,
      reason: "customer_request",
      intent: "order",
      language: "en",
      sentiment: -0.62,
      tier: "standard",
      summary: ORDER_HANDOFF,
      handler: "order_tracking",
      frustrated: true,
      enqueued_at: ago(4),
    })],
    waiting: [
      entry({ conversation_id: "conv-bill-220", customer_id: "cust-acme-jordan", customerName: "Jordan Lee", status: "waiting", priority: 3, reason: "billing_dispute", intent: "billing", language: "en", sentiment: -0.8, tier: "vip", summary: ACME_DETAILS["conv-bill-220"].summary, handler: "billing", frustrated: true, position: 1, estimated_wait_seconds: 120, enqueued_at: ago(2) }),
      entry({ conversation_id: "conv-tech-18", customer_id: "cust-acme-sam", customerName: "Sam Okonkwo", status: "waiting", priority: 1, reason: "troubleshooting_exhausted", intent: "technical", language: "en", sentiment: -0.35, tier: "standard", summary: ACME_DETAILS["conv-tech-18"].summary, handler: "technical_support", frustrated: false, position: 2, estimated_wait_seconds: 360, enqueued_at: ago(1) }),
    ],
    assigned: [entry({ conversation_id: "conv-ret-77", customer_id: "cust-acme-maya", customerName: "Maya Chen", status: "assigned", priority: 2, reason: "refund_approval_required", intent: "returns", language: "en", sentiment: -0.1, tier: "standard", summary: ACME_DETAILS["conv-ret-77"].summary, handler: "returns_refunds", frustrated: false, enqueued_at: ago(12), assigned_at: ago(9) })],
    resolved: [],
    details: ACME_DETAILS,
    notes: { "conv-ret-77": notes("Alice Morgan", "Waiting on the returns desk to approve the jacket refund.") },
  };
}

export const ACME_HANDOFF_SUMMARY = ORDER_HANDOFF;
