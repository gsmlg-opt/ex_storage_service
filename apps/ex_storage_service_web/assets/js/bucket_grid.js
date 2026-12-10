import { createElement } from "react";
import { createDuskmoonDataGrid } from "duskmoon_phoenix/react-data-grid";

export const bucketGrid = createDuskmoonDataGrid({
  renderers: {
    bucketLink(name, row) {
      return createElement("a", {
        href: row.href,
        className: "font-medium text-on-surface underline underline-offset-2",
        "data-phx-link": "redirect",
        "data-phx-link-state": "push"
      }, name);
    },
    utcTimestamp(value) {
      if (!value) return "—";
      return createElement("time", { dateTime: value, title: value, className: "tabular-nums" },
        value.replace("T", " ").slice(0, 19));
    }
  }
});
