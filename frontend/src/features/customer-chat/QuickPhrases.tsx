export const QUICK_PHRASES = [
  "Where is my order?",
  "Can I return this product?",
  "I need technical support.",
  "I want to speak to a human.",
  "Why was I charged twice?",
  "I want to file a complaint.",
];

/** One-click demo phrases; each is sent as a normal message. */
export function QuickPhrases({ onPick, disabled }: { onPick: (phrase: string) => void; disabled?: boolean }) {
  return (
    <div className="eh-phrases" role="group" aria-label="Quick demo phrases">
      {QUICK_PHRASES.map((phrase) => (
        <button key={phrase} type="button" className="eh-chip" onClick={() => onPick(phrase)} disabled={disabled}>
          {phrase}
        </button>
      ))}
    </div>
  );
}
