// Two sub-clusters in one cluster: each its own nodes and log, a namespace in one of them.
export default {
  id: "sub-clusters",
  height: 452,
  alt: "One cluster made of two sub-clusters. Sub-cluster 0 has three nodes, a leader and one log, and holds the namespaces shop and billing. Its three nodes also keep the catalog, the list of nodes and sub-clusters. Sub-cluster 1 has three more nodes, its own leader and its own log, and holds the namespace tracking. A client sends a push for the queue scans, in the namespace tracking, to a node of sub-cluster 0. That node sends it on to sub-cluster 1, whose leader commits it, and the answer comes back the same way.",
  draw(c) {
    const sub = (x, n, spaces, leader, catalog) => {
      c.frame(x, 118, 440, 262, `sub-cluster ${n}`, { tone: "strong", titleTone: "ink", size: 16.5 });
      const nodes = [0, 1, 2].map((i) => c.box(x + 24 + i * 134, 146, 124, 54, `node ${i + 1}`,
        { sub: i === leader ? "leader" : "follower", tone: i === leader ? "accent" : "plain", size: 16, subSize: 13.5 }));
      c.rect(x + 24, 216, 392, 34, { tone: "plain", r: 6 });
      c.text(x + 220, 233, "one log, three copies", { size: 14.5, anchor: "middle", tone: "muted" });
      let tx = x + 24;
      c.text(tx, 282, "namespaces", { size: 14, tone: "muted" });
      tx += 96;
      for (const s of spaces) tx += c.tag(tx, 282, s, { tone: "info", mono: true, size: 14 }).w + 10;
      if (catalog) {
        c.rect(x + 24, 310, 392, 46, { tone: "muted", r: 6 });
        c.text(x + 220, 333, "the catalog: nodes, sub-clusters, moves", { size: 14, anchor: "middle", tone: "muted" });
      }
      return nodes;
    };
    const a = sub(30, 0, ["shop", "billing"], 0, true);
    const b = sub(530, 1, ["tracking"], 1, false);
    c.box(160, 14, 180, 54, "client", { tone: "ghost", size: 17, sub: "push to scans", subSize: 14 });
    c.arrow([[226, 72], [226, 142]], { tone: "ink" });
    c.arrow([[a[1].x + 92, 142], [a[1].x + 92, 92], [b[1].cx, 92], [b[1].cx, 142]], { tone: "accent", width: 2 });
    c.text(530, 78, "scans is in tracking: sent on to sub-cluster 1", { size: 14.5, anchor: "middle", tone: "accent", weight: 500 });
    c.text(500, 408, "Any node takes any call. A namespace lives in one sub-cluster, and what it writes commits in that log.", { size: 14.5, anchor: "middle", weight: 500 });
    c.text(500, 432, "Adding a sub-cluster adds a log and a leader. No node that already runs is restarted.", { size: 14, anchor: "middle", tone: "muted", italic: true });
  },
};
