import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";

import type { ToolApprovalMode } from "../../bridge/types";
import { Dialog } from "../../components/ui/Dialog";
import { Icon, type IconName } from "../../components/ui/Icon";
import { useI18n } from "../../i18n/I18nProvider";
import "./PermissionMenu.css";

const modes = ["ask", "auto", "full"] as const;
const icons: Record<ToolApprovalMode, IconName> = {
  ask: "shield-question",
  auto: "shield-check",
  full: "unlock",
};

interface PermissionMenuProps {
  open: boolean;
  disabled: boolean;
  mode: ToolApprovalMode | undefined;
  onOpenChange: (open: boolean) => void;
  onSelect: (mode: ToolApprovalMode) => void;
}

export function PermissionMenu({ open, disabled, mode, onOpenChange, onSelect }: PermissionMenuProps) {
  const { t } = useI18n();
  const [dialog, setDialog] = useState<"help" | "confirm" | null>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const menu = useRef<HTMLDivElement>(null);
  const menuId = useId();

  useEffect(() => {
    if (open) {
      const selected = menu.current?.querySelector<HTMLButtonElement>('[aria-checked="true"]');
      (selected ?? menu.current?.querySelector("button"))?.focus();
    }
  }, [open]);

  function dismiss() {
    onOpenChange(false);
    trigger.current?.focus();
  }

  function navigate(event: KeyboardEvent<HTMLDivElement>) {
    if (event.key === "Escape" || event.key === "Tab") {
      if (event.key === "Escape") event.preventDefault();
      dismiss();
      return;
    }
    if (!["ArrowDown", "ArrowUp", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const buttons = Array.from(event.currentTarget.querySelectorAll<HTMLButtonElement>("button:not(:disabled)"));
    const current = buttons.findIndex((button) => button === document.activeElement);
    const next = event.key === "Home" ? 0 : event.key === "End" ? buttons.length - 1
      : (current + (event.key === "ArrowDown" ? 1 : -1) + buttons.length) % buttons.length;
    buttons[next]?.focus();
  }

  function choose(next: ToolApprovalMode) {
    dismiss();
    if (next === mode || !mode) return;
    if (next === "full") setDialog("confirm");
    else onSelect(next);
  }

  return (
    <>
      <button
        ref={trigger}
        type="button"
        className="composer__pill permission-trigger"
        data-mode={mode}
        disabled={disabled}
        aria-haspopup="menu"
        aria-expanded={open}
        aria-controls={open ? menuId : undefined}
        title={t("composer.permission")}
        onClick={() => onOpenChange(!open)}
        onKeyDown={(event) => {
          if (event.key === "ArrowDown" || event.key === "ArrowUp") {
            event.preventDefault();
            onOpenChange(true);
          }
        }}
      >
        <Icon name={mode ? icons[mode] : "shield"} size={17} />
        <span>{t(mode ? `approvalMode.${mode}` : "approvalMode.server")}</span>
        <Icon name="chevron-down" size={12} className="composer__pill-chevron" />
      </button>
      {open && (
        <div id={menuId} className="permission-menu" role="menu" aria-label={t("composer.permission")} ref={menu} onKeyDown={navigate}>
          <div className="permission-menu__header">
            <span>{t("approvalMode.question")}</span>
            <button type="button" role="menuitem" tabIndex={-1} onClick={() => { dismiss(); setDialog("help"); }}>
              {t("approvalMode.learn")}
            </button>
          </div>
          {!mode && <p className="permission-menu__unavailable">{t("approvalMode.unsupported")}</p>}
          {modes.map((item) => (
            <button
              key={item}
              type="button"
              role="menuitemradio"
              className="permission-option"
              data-mode={item}
              disabled={!mode}
              tabIndex={-1}
              aria-checked={mode === item}
              aria-label={t(`approvalMode.${item}`)}
              aria-describedby={`${menuId}-${item}`}
              onClick={() => choose(item)}
            >
              <Icon name={icons[item]} size={18} />
              <span>
                <strong>{t(`approvalMode.${item}`)}</strong>
                <span id={`${menuId}-${item}`}>{t(`approvalMode.${item}Hint`)}</span>
              </span>
              {mode === item && <Icon name="check" size={16} />}
            </button>
          ))}
        </div>
      )}
      {dialog === "help" && (
        <Dialog title={t("approvalMode.question")} icon="shield" onClose={() => setDialog(null)}>
          <div className="permission-guide">
            {modes.map((item) => (
              <div key={item} data-mode={item}>
                <Icon name={icons[item]} size={19} />
                <div>
                  <strong>{t(`approvalMode.${item}`)}</strong>
                  <p>{t(`approvalMode.${item}Detail`)}</p>
                </div>
              </div>
            ))}
            <p>{t("approvalMode.duration")}</p>
          </div>
          <div className="dialog-actions">
            <button type="button" className="btn btn-primary" onClick={() => setDialog(null)}>{t("settings.dismiss")}</button>
          </div>
        </Dialog>
      )}
      {dialog === "confirm" && (
        <Dialog title={t("approvalMode.confirmTitle")} icon="shield-alert" onClose={() => setDialog(null)}>
          <div className="permission-guide">
            <p>{t("approvalMode.confirmBody")}</p>
            <p>{t("approvalMode.duration")}</p>
          </div>
          <div className="dialog-actions">
            <button type="button" className="btn" onClick={() => setDialog(null)}>{t("common.cancel")}</button>
            <button type="button" className="btn btn-danger" disabled={!mode || disabled} onClick={() => {
              onSelect("full");
              setDialog(null);
            }}>{t("approvalMode.confirm")}</button>
          </div>
        </Dialog>
      )}
    </>
  );
}
