// A transaction whose namespaces live in two sub-clusters.
export default {
  id: "cross-sub-clusters",
  height: 479,
  alt: "A transaction acks a message in billing, which lives in sub-cluster 0, and pushes to tracking, which lives in sub-cluster 1. The node that took the call sends each sub-cluster its part. Each one checks its part, writes it to its log and holds the keys and partitions it needs. When both have said yes, the decision is written once, in one of the two. Then each one applies its part, and the client gets one answer. If either had said no, both would have dropped their part.",
  draw(c) {
    c.sequence(
      [{ id: "c", label: "client" }, { id: "n", label: "any node" }, { id: "a", label: "sub-cluster 0", tone: "strong", sub: "billing" }, { id: "b", label: "sub-cluster 1", tone: "strong", sub: "tracking" }],
      [
        { from: "c", to: "n", label: "ack bills, push scans" },
        { from: "n", to: "a", label: "prepare the ack" },
        { from: "n", to: "b", label: "prepare the push" },
        { from: "a", to: "n", label: "yes, written and held", reply: true },
        { from: "b", to: "n", label: "yes, written and held", reply: true },
        { note: "both said yes: commit, written once, here", over: "a", tone: "accent" },
        { from: "n", to: "a", label: "apply the ack" },
        { from: "n", to: "b", label: "apply the push" },
        { from: "n", to: "c", label: "committed", reply: true, tone: "ok" },
      ],
      { y: 10, rowH: 42, x0: 90, x1: 900 },
    );
  },
};
