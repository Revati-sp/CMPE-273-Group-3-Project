import { type InputHTMLAttributes, type ReactNode, type SelectHTMLAttributes, useId } from "react";

interface FieldShell {
  label: ReactNode;
  hint?: ReactNode;
}

/** Labelled text input. The label is a real <label>, so clicking it focuses the input. */
export function TextField({ label, hint, className = "", ...input }: FieldShell & InputHTMLAttributes<HTMLInputElement>) {
  const id = useId();
  const hintId = hint ? `${id}-hint` : undefined;
  return (
    <label className="eh-field" htmlFor={id}>
      {label}
      <input id={id} className={`eh-input ${className}`} aria-describedby={hintId} {...input} />
      {hint && <span id={hintId} className="eh-field__hint">{hint}</span>}
    </label>
  );
}

export function SelectField({ label, hint, children, className = "", ...select }: FieldShell & SelectHTMLAttributes<HTMLSelectElement>) {
  const id = useId();
  return (
    <label className="eh-field" htmlFor={id}>
      {label}
      <select id={id} className={`eh-select ${className}`} {...select}>
        {children}
      </select>
      {hint && <span className="eh-field__hint">{hint}</span>}
    </label>
  );
}
