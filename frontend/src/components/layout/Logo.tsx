/** EngageHub wordmark: a teal speech-bubble mark with a hub node, and the product name. */
export function Logo({ tagline = false, tone = "light" }: { tagline?: boolean; tone?: "light" | "dark" }) {
  return (
    <span className={`eh-logo ${tone === "dark" ? "eh-logo--dark" : ""}`}>
      <span className="eh-logo__mark" aria-hidden="true">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
          <path d="M20 11.5a7.5 7.5 0 0 1-10.9 6.7L4 19.5l1.3-4.6A7.5 7.5 0 1 1 20 11.5Z" />
          <circle cx="12.5" cy="11.5" r="1.6" fill="currentColor" stroke="none" />
          <path d="M12.5 9.9V7.5M14 12.4l2 1.3M11 12.4l-2 1.3" />
        </svg>
      </span>
      <span>
        <span className="eh-logo__text">EngageHub</span>
        {tagline && <span className="eh-logo__tagline">Resilient customer engagement</span>}
      </span>
    </span>
  );
}
