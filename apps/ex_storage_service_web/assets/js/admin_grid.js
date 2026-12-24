import { createElement } from "react";
import { DmIcon } from "@duskmoon-dev/components/icon";
import add from "@duskmoon-dev/icons/ui/add";
import closeCircle from "@duskmoon-dev/icons/ui/close-circle";
import eye from "@duskmoon-dev/icons/ui/eye";
import folder from "@duskmoon-dev/icons/ui/folder";
import power from "@duskmoon-dev/icons/ui/power";
import settings from "@duskmoon-dev/icons/ui/settings";
import trash from "@duskmoon-dev/icons/ui/trash";
import { createDuskmoonDataGrid } from "duskmoon_phoenix/react-data-grid";

function actionIcon(icon) {
  return createElement(DmIcon, { icon, size: 14, decorative: true });
}

export const adminGrid = createDuskmoonDataGrid({
  actionIcons: {
    clear: actionIcon(closeCircle),
    create: actionIcon(add),
    open: actionIcon(eye),
    files: actionIcon(folder),
    settings: actionIcon(settings),
    status: actionIcon(power),
    delete: actionIcon(trash)
  },
  stateRenderers: {
    create(sendAction) {
      return createElement("button", {
        type: "button", className: "btn btn-sm btn-primary", onClick: () => sendAction("create")
      }, "Create");
    }
  },
  renderers: {
    resourceLink(name, row) {
      return createElement("a", {
        href: row.href, title: name,
        className: "font-medium text-on-surface hover:underline underline-offset-2",
        "data-phx-link": "redirect",
        "data-phx-link-state": "push"
      }, name);
    },
    resourceId(value) {
      return createElement("code", { title: value, className: "text-on-surface-variant" }, value);
    },
    userStatus(status) {
      const color = status === "active" ? "badge-success" : "badge-error";
      return createElement("span", { className: `badge badge-sm badge-soft ${color}` }, status);
    },
    utcTimestamp(value) {
      if (!value) return "—";
      return createElement("time", { dateTime: value, title: value, className: "tabular-nums" },
        value.replace("T", " ").slice(0, 19));
    }
  }
});
