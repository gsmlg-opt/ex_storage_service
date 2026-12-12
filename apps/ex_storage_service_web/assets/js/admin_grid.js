import { createElement } from "react";
import { createDuskmoonDataGrid } from "duskmoon_phoenix/react-data-grid";

function icon(d) {
  return createElement("svg", {
    "aria-hidden": true, width: 14, height: 14, viewBox: "0 0 24 24",
    fill: "none", stroke: "currentColor", strokeWidth: 1.75,
    strokeLinecap: "round", strokeLinejoin: "round"
  }, createElement("path", { d }));
}

export const adminGrid = createDuskmoonDataGrid({
  actionIcons: {
    clear: icon("M5 5h14v14H5zM9 9l6 6m0-6-6 6"),
    create: icon("M5 12h14M12 5v14"),
    open: icon("M2 12Q12 -3 22 12Q12 27 2 12ZM15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0"),
    files: icon("M3 6a1 1 0 0 1 1-1h6l2 3h8a1 1 0 0 1 1 1v10H3ZM3 11h18"),
    settings: icon("M3 7h4m4 0h10M3 17h10m4 0h4M7 5h4v4H7zM13 15h4v4h-4z"),
    status: icon("M9 6h6a6 6 0 0 1 0 12H9A6 6 0 0 1 9 6ZM18 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0"),
    delete: icon("M4 6h16M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7m4-7v7")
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
