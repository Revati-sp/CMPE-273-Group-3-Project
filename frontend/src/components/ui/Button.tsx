import { type ButtonHTMLAttributes, forwardRef, type ReactNode } from "react";
import { Icon, type IconName } from "../icons/Icon";

export type ButtonVariant = "primary" | "secondary" | "ghost" | "danger";

export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant;
  size?: "md" | "sm";
  icon?: IconName;
  /** Shows a spinner and disables the button. */
  loading?: boolean;
  children?: ReactNode;
}

/** Accessible button: always a real <button>, type="button" unless stated, visible focus ring. */
export const Button = forwardRef<HTMLButtonElement, ButtonProps>(function Button(
  { variant = "secondary", size = "md", icon, loading = false, disabled, className = "", children, type = "button", ...rest },
  ref,
) {
  const classes = ["eh-btn", `eh-btn--${variant}`, size === "sm" ? "eh-btn--sm" : "", className].filter(Boolean).join(" ");
  return (
    <button ref={ref} type={type} className={classes} disabled={disabled || loading} aria-busy={loading || undefined} {...rest}>
      {loading ? <span className="eh-btn__spinner" aria-hidden="true" /> : icon && <Icon name={icon} size={size === "sm" ? 15 : 17} />}
      {children}
    </button>
  );
});

/** Square button with only an icon. ``label`` is required: it is the accessible name. */
export const IconButton = forwardRef<HTMLButtonElement, Omit<ButtonProps, "children" | "icon"> & { icon: IconName; label: string }>(
  function IconButton({ icon, label, variant = "ghost", className = "", ...rest }, ref) {
    return (
      <Button ref={ref} variant={variant} className={`eh-btn--icon ${className}`} aria-label={label} title={label} {...rest}>
        <Icon name={icon} size={19} />
      </Button>
    );
  },
);
