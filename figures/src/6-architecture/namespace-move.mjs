// A namespace moves to another sub-cluster while its clients work.
export default {
  id: "namespace-move",
  height: 372,
  alt: "A namespace moves from sub-cluster 0 to sub-cluster 1, over time. Sub-cluster 0 serves it while its messages and rows are copied and the changes made meanwhile are followed. Then there is a short pause, in which the last changes are copied and the two sides are compared. Sub-cluster 0 gives the namespace away, and sub-cluster 1 serves it from there on. Sub-cluster 0 keeps its copy for an hour, so the move can be undone, and then deletes it.",
  draw(c) {
    const x = { start: 150, pause: 560, take: 612, end: 965 };
    c.text(20, 84, "sub-cluster 0", { size: 16, weight: 600 });
    c.text(20, 226, "sub-cluster 1", { size: 16, weight: 600 });
    c.rect(x.start, 60, x.pause - x.start, 48, { tone: "accent", r: 6 });
    c.text((x.start + x.pause) / 2, 84, "serves the namespace", { size: 16, anchor: "middle", weight: 600 });
    c.rect(x.take, 60, x.end - x.take, 48, { tone: "ghost", r: 6 });
    c.text((x.take + x.end) / 2, 84, "keeps its copy: undo for an hour", { size: 14.5, anchor: "middle", tone: "muted" });
    c.rect(x.start, 202, x.pause - x.start, 48, { tone: "ghost", r: 6 });
    c.text((x.start + x.pause) / 2, 226, "holds what has been copied", { size: 14.5, anchor: "middle", tone: "muted" });
    c.rect(x.take, 202, x.end - x.take, 48, { tone: "accent", r: 6 });
    c.text((x.take + x.end) / 2, 226, "serves the namespace", { size: 16, anchor: "middle", weight: 600 });
    const down = (px, label) => c.arrow([[px, 114], [px, 196]], { tone: "ink", label, size: 14.5 });
    down(196, "messages");
    down(318, "rows");
    down(412, "what changed\nmeanwhile");
    c.rect(x.pause, 46, x.take - x.pause, 218, { tone: "danger", r: 6 });
    c.text((x.pause + x.take) / 2, 155, "pause", { size: 14.5, anchor: "middle", weight: 600 });
    c.arrow([[x.start, 300], [x.end, 300]], { tone: "muted", width: 1.4 });
    c.text(x.end, 320, "time", { size: 14, anchor: "end", tone: "muted" });
    c.text(x.start, 320, "clients read and write all along", { size: 14, tone: "muted" });
    c.text((x.pause + x.take) / 2, 320, "calls wait", { size: 14, anchor: "middle", tone: "danger", weight: 500 });
    c.text(500, 354, "In the pause the last changes are copied and both sides are compared. If anything differs, sub-cluster 0 goes on as before.", { size: 14, anchor: "middle", weight: 500 });
  },
};
