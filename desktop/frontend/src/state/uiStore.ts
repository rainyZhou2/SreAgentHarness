import { create } from "zustand";

import type {
  ActionBlockData,
  EvidenceBlockData,
  ToolApprovalMode,
  ToolGroupBlockData,
  WorkBlockData,
} from "../bridge/types";

const SIDEBAR_KEY = "sre.ui.sidebarCollapsed";

export type WorkspaceView = "conversation" | "trace";

interface ApprovalPreference {
  scope: string;
  mode: ToolApprovalMode;
}

export type DrawerState =
  | { type: "evidence"; runId: string; block: EvidenceBlockData }
  | { type: "action"; runId: string; runVersion: number; block: ActionBlockData }
  | { type: "work"; runId: string; block: WorkBlockData }
  | { type: "tool-group"; runId: string; block: ToolGroupBlockData };

interface UiState {
  sidebarCollapsed: boolean;
  search: string;
  currentSessionId: string | null;
  toolApproval: ApprovalPreference | null;
  workspaceView: WorkspaceView;
  drawer: DrawerState | null;
  settingsSection: "account" | "models" | null;
  approvalsOpen: boolean;
  worksOpen: boolean;
  toolsOpen: boolean;
  graphRef?: string;
  openGraph: (ref: string) => void;
  memoryOpen: boolean;
  notice: string | null;
  drafts: Record<string, string>;

  toggleSidebar: () => void;
  setSearch: (search: string) => void;
  setCurrentSession: (sessionID: string | null, approval?: ApprovalPreference) => void;
  setToolApproval: (approval: ApprovalPreference) => void;
  setWorkspaceView: (view: WorkspaceView) => void;
  openDrawer: (drawer: DrawerState) => void;
  closeDrawer: () => void;
  openSettings: (section?: "account" | "models") => void;
  closeSettings: () => void;
  openApprovals: () => void;
  closeApprovals: () => void;
  openWorks: () => void;
  closeWorks: () => void;
  openTools: () => void;
  closeTools: () => void;
  openMemory: () => void;
  closeMemory: () => void;
  showNotice: (notice: string) => void;
  clearNotice: () => void;
  setDraft: (key: string, text: string) => void;
  clearDraft: (key: string) => void;
}

function readSidebarCollapsed(): boolean {
  try {
    return window.localStorage.getItem(SIDEBAR_KEY) === "true";
  } catch {
    return false;
  }
}

function persistSidebar(collapsed: boolean): void {
  try {
    window.localStorage.setItem(SIDEBAR_KEY, String(collapsed));
  } catch {
    // The layout preference is best effort.
  }
}

let drawerTrigger: HTMLElement | null = null;

export const useUiStore = create<UiState>((set, get) => ({
  sidebarCollapsed: readSidebarCollapsed(),
  search: "",
  currentSessionId: null,
  toolApproval: null,
  workspaceView: "conversation",
  drawer: null,
  settingsSection: null,
  approvalsOpen: false,
  worksOpen: false,
  toolsOpen: false,
  memoryOpen: false,
  notice: null,
  drafts: {},

  toggleSidebar: () => {
    const collapsed = !get().sidebarCollapsed;
    persistSidebar(collapsed);
    set({ sidebarCollapsed: collapsed });
  },

  setSearch: (search) => set({ search }),

  setCurrentSession: (sessionID, approval) =>
    set((state) => ({
      currentSessionId: sessionID,
      workspaceView: "conversation",
      toolApproval: approval ?? (sessionID && sessionID === state.currentSessionId ? state.toolApproval : null),
    })),

  setToolApproval: (toolApproval) => set({ toolApproval }),

  setWorkspaceView: (workspaceView) => set({ workspaceView }),

  openDrawer: (drawer) => {
    const active = document.activeElement;
    drawerTrigger = active instanceof HTMLElement ? active : null;
    set({ drawer });
  },

  closeDrawer: () => {
    const trigger = drawerTrigger;
    drawerTrigger = null;
    set({ drawer: null });
    if (trigger && trigger.isConnected) {
      window.requestAnimationFrame(() => trigger.focus());
    }
  },

  openSettings: (section = "account") => set({ settingsSection: section }),
  closeSettings: () => set({ settingsSection: null }),

  openApprovals: () => set({ approvalsOpen: true }),
  closeApprovals: () => set({ approvalsOpen: false }),
  openWorks: () => set({ worksOpen: true }),
  closeWorks: () => set({ worksOpen: false }),
  openTools: () => set({ toolsOpen: true, graphRef: undefined }),
  openGraph: (ref) => set({ toolsOpen: true, graphRef: ref }),
  closeTools: () => set({ toolsOpen: false, graphRef: undefined }),
  openMemory: () => set({ memoryOpen: true }),
  closeMemory: () => set({ memoryOpen: false }),
  showNotice: (notice) => set({ notice }),
  clearNotice: () => set({ notice: null }),

  setDraft: (key, text) => set((state) => ({ drafts: { ...state.drafts, [key]: text } })),
  clearDraft: (key) =>
    set((state) => {
      const next = { ...state.drafts };
      delete next[key];
      return { drafts: next };
    }),
}));
