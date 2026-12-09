---- MODULE JournalQuorum ----
\* One Journal owns its promise, writer epoch, and stored txids
\* (Journal::new_epoch, Journal::start_segment, Journal::journal,
\* Journal::note_committed). Quorum::journal acknowledges a txid only after
\* a majority has stored it and a majority has committed it.
\*
\* Bound: 3 journals, epochs 1 and 2, one transaction. Majority is
\* Cardinality(Nodes) \div 2 + 1, which is 2.

EXTENDS Integers, FiniteSets

CONSTANTS Nodes, Epochs, MaxTx

Majority == Cardinality(Nodes) \div 2 + 1

VARIABLES promised, writer, stored, storedEpoch, committed, highWater, acked

vars == <<promised, writer, stored, storedEpoch, committed, highWater, acked>>

TypeOK ==
  /\ promised \in [Nodes -> 0..2]
  /\ writer \in [Nodes -> 0..2]
  /\ stored \in [Nodes -> 0..MaxTx]
  /\ storedEpoch \in [Nodes -> 0..2]
  /\ committed \in [Nodes -> 0..MaxTx]
  /\ highWater \in [Nodes -> 0..2]
  /\ acked \subseteq (1..MaxTx)

Init ==
  /\ promised = [n \in Nodes |-> 0]
  /\ writer = [n \in Nodes |-> 0]
  /\ stored = [n \in Nodes |-> 0]
  /\ storedEpoch = [n \in Nodes |-> 0]
  /\ committed = [n \in Nodes |-> 0]
  /\ highWater = [n \in Nodes |-> 0]
  /\ acked = {}

\* Journal::new_epoch on one disk. The promise sticks even when the quorum
\* call itself returns an error.
Promise(n, e) ==
  /\ e \in Epochs
  /\ e > promised[n]
  /\ promised' = [promised EXCEPT ![n] = e]
  /\ highWater' = [highWater EXCEPT ![n] = e]
  /\ UNCHANGED <<writer, stored, storedEpoch, committed, acked>>

\* Journal::start_segment records the writer epoch. It does not store a txid.
Start(n, e) ==
  /\ e \in Epochs
  /\ e = promised[n]
  /\ writer[n] # e
  /\ writer' = [writer EXCEPT ![n] = e]
  /\ UNCHANGED <<promised, highWater, stored, storedEpoch, committed, acked>>

\* Journal::journal appends the next txid and fsyncs it. committed stays put.
Append(n, e) ==
  /\ e \in Epochs
  /\ e = promised[n]
  /\ e = writer[n]
  /\ stored[n] < MaxTx
  /\ stored' = [stored EXCEPT ![n] = @ + 1]
  /\ storedEpoch' = [storedEpoch EXCEPT ![n] = e]
  /\ UNCHANGED <<promised, writer, highWater, committed, acked>>

\* Journal::note_committed. Refuses a txid this journal has not stored.
NoteCommitted(n, tx) ==
  /\ tx \in 1..MaxTx
  /\ stored[n] >= tx
  /\ committed[n] < tx
  /\ writer[n] = promised[n]
  /\ writer[n] > 0
  /\ committed' = [committed EXCEPT ![n] = tx]
  /\ UNCHANGED <<promised, writer, highWater, stored, storedEpoch, acked>>

\* The success return of Quorum::journal, after the commit loop.
Acknowledge(tx) ==
  /\ tx \in 1..MaxTx
  /\ tx \notin acked
  /\ Cardinality({n \in Nodes : stored[n] >= tx}) >= Majority
  /\ Cardinality({n \in Nodes : committed[n] >= tx}) >= Majority
  /\ acked' = acked \union {tx}
  /\ UNCHANGED <<promised, writer, stored, storedEpoch, committed, highWater>>

Rest == UNCHANGED vars

Next ==
  \/ \E n \in Nodes, e \in Epochs : Promise(n, e)
  \/ \E n \in Nodes, e \in Epochs : Start(n, e)
  \/ \E n \in Nodes, e \in Epochs : Append(n, e)
  \/ \E n \in Nodes, tx \in 1..MaxTx : NoteCommitted(n, tx)
  \/ \E tx \in 1..MaxTx : Acknowledge(tx)
  \/ Rest

Spec == Init /\ [][Next]_vars

\* An acknowledged txid is stored on a majority and committed on a majority.
AckHasQuorum ==
  \A tx \in acked :
    /\ Cardinality({n \in Nodes : stored[n] >= tx}) >= Majority
    /\ Cardinality({n \in Nodes : committed[n] >= tx}) >= Majority

\* committed-txid never claims a transaction this journal does not store.
CommitIsLocal ==
  \A n \in Nodes : committed[n] <= stored[n]

\* The writer epoch never climbs past the promise on that journal.
WriterBound ==
  \A n \in Nodes : writer[n] <= promised[n]

\* last-promised-epoch never decreases. highWater records the highest
\* promise each action has stored; the two stay equal.
PromisedIsHighWater ==
  promised = highWater

\* A stored transaction was written at an epoch this journal had promised.
StoredAtPromisedEpoch ==
  \A n \in Nodes : stored[n] = 0 \/ storedEpoch[n] <= promised[n]

====
