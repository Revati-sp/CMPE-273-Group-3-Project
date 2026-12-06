import { type FormEvent, type KeyboardEvent, useEffect, useRef, useState } from "react";
import { Button } from "../../components/ui/Button";

/**
 * Message input. Enter sends, Shift+Enter adds a line. Typing indicators are sent while the
 * user types and cleared two seconds after the last key or on send.
 */
export function Composer({ onSend, onTyping, disabled, disabledReason }: {
  onSend: (text: string) => void;
  onTyping: (typing: boolean) => void;
  disabled?: boolean;
  disabledReason?: string;
}) {
  const [text, setText] = useState("");
  const typingTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const typing = useRef(false);

  useEffect(() => () => {
    if (typingTimer.current) clearTimeout(typingTimer.current);
  }, []);

  function stopTyping() {
    if (typingTimer.current) clearTimeout(typingTimer.current);
    if (typing.current) onTyping(false);
    typing.current = false;
  }

  function change(value: string) {
    setText(value);
    if (!typing.current && value.trim()) {
      typing.current = true;
      onTyping(true);
    }
    if (typingTimer.current) clearTimeout(typingTimer.current);
    typingTimer.current = setTimeout(stopTyping, 2000);
  }

  function submit(event?: FormEvent) {
    event?.preventDefault();
    const value = text.trim();
    if (!value || disabled) return;
    onSend(value);
    setText("");
    stopTyping();
  }

  function onKeyDown(event: KeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      submit();
    }
  }

  return (
    <form className="eh-composer" onSubmit={submit}>
      <label htmlFor="eh-composer-input" className="eh-visually-hidden">Message</label>
      <textarea
        id="eh-composer-input"
        className="eh-textarea eh-composer__input"
        rows={1}
        placeholder={disabled ? disabledReason : "Ask about orders, returns, billing or technical issues"}
        value={text}
        onChange={(event) => change(event.target.value)}
        onKeyDown={onKeyDown}
        disabled={disabled}
        maxLength={4000}
      />
      <Button type="submit" variant="primary" icon="send" disabled={disabled || !text.trim()}>Send</Button>
    </form>
  );
}
