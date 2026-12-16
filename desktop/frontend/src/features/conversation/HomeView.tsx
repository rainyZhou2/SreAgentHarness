import logo from "../../assets/logo.png";
import { Icon, type IconName } from "../../components/ui/Icon";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { useApprovalsQuery } from "../../hooks/useApprovalsQuery";
import { useWorksQuery } from "../../hooks/useWorksQuery";
import { useI18n } from "../../i18n/I18nProvider";
import type { MessageKey } from "../../i18n/messages";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import "./HomeView.css";

const quickActions: Array<{ title: MessageKey; prompt: MessageKey; icon: IconName }> = [
  { title: "home.quick1Title", prompt: "home.quick1Prompt", icon: "pulse" },
  { title: "home.quick2Title", prompt: "home.quick2Prompt", icon: "cpu" },
  { title: "home.quick3Title", prompt: "home.quick3Prompt", icon: "shield" },
  { title: "home.quick4Title", prompt: "home.quick4Prompt", icon: "target" },
];

export function HomeView() {
  const { t } = useI18n();
  const { scope, mode, offline } = useConnection();
  const setDraft = useUiStore((state) => state.setDraft);
  const openWorks = useUiStore((state) => state.openWorks);
  const openApprovals = useUiStore((state) => state.openApprovals);
  const works = useWorksQuery(scope, true, "active");
  const approvals = useApprovalsQuery(scope, true);

  const worksCount = works.data?.items.length ?? 0;
  const approvalsCount = approvals.data?.approvals.length ?? 0;

  function prefill(prompt: string) {
    const input = document.getElementById("composer-input") as HTMLTextAreaElement | null;
    if (!input || input.disabled) return;
    const draft = useUiStore.getState().drafts.home ?? "";
    const separator = draft && !draft.endsWith("\n") ? "\n" : "";
    setDraft("home", draft + separator + prompt);
    input.focus();
  }

  return (
    <div className="home-view">
      <div className="home-view__hero">
        <div className="home-view__mark-wrap">
          <img className="home-view__logo" src={logo} alt="" />
        </div>
        <div className="home-view__status-strip">
          <StatusBadge
            tone={offline ? "warning" : "positive"}
            label={offline ? t("connection.offline") : t("connection.connected")}
          />
          <span className="chip">{mode === "remote" ? t("connection.remoteMode") : t("connection.localMode")}</span>
          {worksCount > 0 ? (
            <button type="button" className="home-status-pill" onClick={openWorks}>
              <Icon name="pulse" size={13} />
              <span>{t("works.title")}: {worksCount}</span>
            </button>
          ) : null}
          {approvalsCount > 0 ? (
            <button type="button" className="home-status-pill home-status-pill--alert" onClick={openApprovals}>
              <Icon name="check-circle" size={13} />
              <span>{t("approvals.title")}: {approvalsCount}</span>
            </button>
          ) : null}
        </div>
        <div className="home-view__intro">
          <h1>{t("home.title")}</h1>
          <p>{t("home.subtitle")}</p>
        </div>
      </div>

      <div className="home-view__grid">
        {quickActions.map((action) => (
          <button
            key={action.title}
            type="button"
            className="home-card"
            onClick={() => prefill(t(action.prompt))}
          >
            <div className="home-card__head">
              <span className="home-card__icon" aria-hidden="true">
                <Icon name={action.icon} size={16} />
              </span>
              <span className="home-card__title">{t(action.title)}</span>
              <Icon name="arrow-up" size={14} className="home-card__arrow" />
            </div>
            <span className="home-card__prompt">{t(action.prompt)}</span>
          </button>
        ))}
      </div>
      <p className="home-view__hint">{t("home.quickHint")}</p>
    </div>
  );
}
