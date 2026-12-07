export const QUICK_PHRASES = [
  "Where is my order?",
  "Can I return my product?",
  "What is the price of this product?",
  "Why was I charged twice?",
  "My product is not working.",
  "What are your FAQs?",
  "I want to file a complaint.",
  "I want to speak to a human.",
  // Outside every supported category: goes straight to the human queue.
  "What is the weather today?",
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
