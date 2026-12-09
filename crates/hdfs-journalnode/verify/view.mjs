const nodes = ["n1", "n2", "n3"];

const count = (v, epoch) => nodes.filter((node) => v.promised[node] >= epoch).length;

const anyStored = (v) => nodes.some((node) => v.stored[node] >= 1);

const acked = (v) => v.acked.length > 0;

export const title = "Journal quorum";

export const state = (v) => {
  if (acked(v)) return "Write acknowledged";
  if (anyStored(v)) return "Transaction stored";
  if (count(v, 2) >= 2) return "Majority promised the newer epoch";
  if (count(v, 1) >= 2) return "Majority promised the first epoch";
  if (nodes.some((node) => v.promised[node] > 0)) return "Promise held by a minority";
  return "No epoch promised";
};

export const group = (v) => {
  if (acked(v)) return "Acknowledged";
  if (anyStored(v)) return "Stored";
  if (count(v, 1) >= 2) return "Promised";
  return "Waiting";
};

export const colors = {
  Waiting: "tan",
  Promised: "blue",
  Stored: "orange",
  Acknowledged: "teal",
};

export const step = (action) => {
  if (action.startsWith("Promise")) return "a journal accepts a higher epoch";
  if (action.startsWith("Start")) return "a journal records the writer epoch";
  if (action.startsWith("Append")) return "a journal stores the transaction";
  if (action.startsWith("NoteCommitted")) return "a journal records the commit";
  if (action.startsWith("Acknowledge")) return "the writer acknowledges the transaction";
  if (action === "Rest") return "the journals wait";
  return null;
};
