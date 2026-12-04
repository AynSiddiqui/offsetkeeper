----------------------------- MODULE Streaming -----------------------------
(* Bounded model of streaming ByKey (v0.5): admission ledger, key lanes,
   prefix commit, ownership fence, cooperative rebalance, loss and crash.
   Offsets are dense and start at 0; the commit is the next offset to read. *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  Members, Parts,
  Keys,          \* Keys[o+1] is the key of offset o in every partition; "nil" is one lane
  W,             \* most records in one era's ledger
  MaxGen, MaxId, \* bounds: group generations, member ids per member
  MaxExpire, MaxCrash, MaxTimeout, MaxShutdown,
  Fence,         \* TRUE: broker rejects a commit whose member id or generation is stale
  AckGate,       \* TRUE: committer sends only when (member, gen) = the pair onAssigned stored
  BrokenChain,   \* TRUE: a new era waits only for the previous era (the v0.3 design), not the whole set
  SilentRejoin,  \* TRUE: kgo may take a new member id while keeping partitions (not v1.22.4)
  NoFIFO         \* TRUE: a timed-out commit may land after a newer one from the same member id

VARIABLES
  gen, bmem, asg, ckpt, hi, rewound,      \* broker (hi: highest checkpoint ever, history)
  cid, ids, cgen, got, ack, phase,        \* member: group state
  closing,                                \* member: Run is shutting down
  era, pend, drain,                       \* member: ledger, commit in flight, draining eras
  run, orphans, settled,                  \* handlers, timed-out requests, history
  expired, crashed, timeouts, shutdowns

broker == <<gen, bmem, asg, ckpt, hi, rewound>>
group == <<cid, ids, cgen, got, ack, phase, closing>>
budget == <<expired, crashed, timeouts, shutdowns>>
vars == <<broker, group, era, pend, drain, run, orphans, settled, budget>>

KeysDef == <<"a", "a", "b", "nil">>
None == "none"
NoReq == [res |-> "none"]
N == Len(Keys)
Key(o) == Keys[o + 1]
NoAck == <<0, 0>>
DeadEra(i) == [st |-> "dead", id |-> i, base |-> 0, win |-> <<>>]

Init ==
  /\ gen = 0 /\ bmem = [m \in Members |-> 0] /\ asg = [p \in Parts |-> None]
  /\ ckpt = [p \in Parts |-> 0] /\ hi = ckpt /\ rewound = {}
  /\ cid = [m \in Members |-> 0] /\ ids = [m \in Members |-> 0]
  /\ cgen = [m \in Members |-> 0] /\ got = [m \in Members |-> {}]
  /\ ack = [m \in Members |-> NoAck] /\ phase = [m \in Members |-> "stable"]
  /\ era = [m \in Members |-> [p \in Parts |-> DeadEra(0)]]
  /\ closing = [m \in Members |-> FALSE]
  /\ pend = [m \in Members |-> NoReq]
  /\ drain = [m \in Members |-> [p \in Parts |-> {}]]
  /\ run = {} /\ orphans = {} /\ settled = {}
  /\ expired = 0 /\ crashed = 0 /\ timeouts = 0 /\ shutdowns = 0

\* Era i of (m, p) still has a handler that has not been abandoned.
Busy(rs, m, p, i) == \E h \in rs : h.m = m /\ h.p = p /\ h.era = i /\ ~h.stuck

\* Per-partition set of draining eras <<id, queued items retained>>. A dead era enters it
\* only while busy, and its queued and held items are dropped (retained = 0).
Torn(m, p) ==
  LET e == era[m][p] IN
  IF e.st # "dead" /\ Busy(run, m, p, e.id) THEN {<<e.id, 0>>} ELSE {}

\* An era removes only itself, when idle or abandoned.
Leaves(rs, h) ==
  IF Busy(rs, h.m, h.p, h.era) THEN drain
  ELSE [drain EXCEPT ![h.m][h.p] = {x \in @ : x[1] # h.era}]

\* Leading run of settled items.
Prefix(w) == CHOOSE k \in 0..Len(w) :
               /\ \A i \in 1..k : w[i] = "ok"
               /\ k = Len(w) \/ w[k + 1] # "ok"

----------------------------------------------------------------------------
(* Group membership: classic protocol, cooperative balancer *)

Rejoin(m) ==
  /\ bmem[m] = 0 /\ ids[m] < MaxId /\ ~closing[m]
  /\ cid[m] = 0 \/ (SilentRejoin /\ phase[m] = "stable")
  /\ ids' = [ids EXCEPT ![m] = @ + 1]
  /\ cid' = [cid EXCEPT ![m] = ids[m] + 1]
  /\ bmem' = [bmem EXCEPT ![m] = ids[m] + 1]
  /\ cgen' = [cgen EXCEPT ![m] = gen]
  /\ UNCHANGED <<gen, asg, ckpt, hi, rewound, got, ack, phase, closing, era, pend, drain, run,
                 orphans, settled, budget>>

\* A new generation completes only once every member has processed the last one.
\* Cooperative: an owned partition can only stay or become free, never jump.
NewGeneration ==
  /\ gen < MaxGen
  /\ \A m \in Members : bmem[m] # 0 => (cid[m] = bmem[m] /\ phase[m] = "stable" /\ cgen[m] = gen)
  /\ \E a \in [Parts -> Members \cup {None}] :
       /\ \A p \in Parts :
            IF asg[p] # None THEN a[p] \in {asg[p], None}
            ELSE IF a[p] = None THEN TRUE ELSE bmem[a[p]] # 0
       /\ asg' = a
  /\ gen' = gen + 1
  /\ UNCHANGED <<bmem, ckpt, hi, rewound, group, era, pend, drain, run, orphans, settled, budget>>

\* Session expiry or rebalance timeout: the broker drops the member.
Expire(m) ==
  /\ bmem[m] # 0 /\ expired < MaxExpire
  /\ expired' = expired + 1
  /\ bmem' = [bmem EXCEPT ![m] = 0]
  /\ asg' = [p \in Parts |-> IF asg[p] = m THEN None ELSE asg[p]]
  /\ UNCHANGED <<gen, ckpt, hi, rewound, group, era, pend, drain, run, orphans, settled,
                 crashed, timeouts, shutdowns>>

\* JoinGroup response: GroupMetadata already returns the new generation here.
JoinResp(m) ==
  /\ cid[m] # 0 /\ bmem[m] = cid[m] /\ cgen[m] < gen /\ phase[m] = "stable"
  /\ cgen' = [cgen EXCEPT ![m] = gen]
  /\ got' = [got EXCEPT ![m] = {p \in Parts : asg[p] = m}]
  /\ phase' = [phase EXCEPT ![m] = "joined"]
  /\ UNCHANGED <<broker, cid, ids, ack, closing, era, pend, drain, run, orphans, settled, budget>>

\* SyncGroup response, then OnPartitionsRevoked for what is no longer assigned.
Sync(m) ==
  /\ phase[m] = "joined" /\ bmem[m] = cid[m]
  /\ era' = [era EXCEPT ![m] = [p \in Parts |->
               IF @[p].st = "live" /\ p \notin got[m] THEN [@[p] EXCEPT !.st = "draining"] ELSE @[p]]]
  /\ phase' = [phase EXCEPT ![m] = "cb"]
  /\ UNCHANGED <<broker, cid, ids, cgen, got, ack, closing, pend, drain, run, orphans, settled,
                 budget>>

Req(m, p, off, i) ==
  [m |-> m, id |-> cid[m], gen |-> cgen[m], p |-> p, off |-> off, era |-> i, res |-> "sent"]

\* One member id writes to one broker connection in order, so a newer request voids its
\* older timed-out ones. NoFIFO drops that: the connection died or the coordinator moved.
Send(m, r) ==
  /\ pend' = [pend EXCEPT ![m] = r]
  /\ orphans' = IF NoFIFO THEN orphans ELSE {o \in orphans : o.m # m \/ o.id # r.id}

\* Drain done (revoke or shutdown): final commit under the member-only rule, then dead.
RevokeFinish(m, p) ==
  LET e == era[m][p] IN
  /\ (phase[m] = "cb" \/ closing[m]) /\ e.st = "draining" /\ pend[m] = NoReq
  /\ ~Busy(run, m, p, e.id)
  /\ IF ack[m][1] = cid[m] /\ Prefix(e.win) > 0
     THEN Send(m, Req(m, p, e.base + Prefix(e.win), e.id))
     ELSE UNCHANGED <<pend, orphans>>
  /\ era' = [era EXCEPT ![m][p] = DeadEra(e.id)]
  /\ UNCHANGED <<broker, group, drain, run, settled, budget>>

\* The callbacks return only after every drain and commit (also a revoke that arrives during shutdown).
\* A closing member creates no new eras.
Assigned(m) ==
  /\ phase[m] = "cb" /\ pend[m] = NoReq
  /\ \A p \in Parts : era[m][p].st # "draining"
  /\ ack' = [ack EXCEPT ![m] = <<cid[m], cgen[m]>>]
  /\ era' = [era EXCEPT ![m] = [p \in Parts |->
               IF p \in got[m] /\ @[p].st = "dead" /\ ~closing[m]
               THEN [st |-> "live", id |-> @[p].id + 1, base |-> ckpt[p], win |-> <<>>]
               ELSE @[p]]]
  /\ got' = [got EXCEPT ![m] = {}]
  /\ phase' = [phase EXCEPT ![m] = "stable"]
  /\ UNCHANGED <<broker, cid, ids, cgen, closing, pend, drain, run, orphans, settled, budget>>

\* OnPartitionsLost: takes commitMu (pend = NoReq), commits nothing. Also a failed sync.
Lost(m) ==
  /\ cid[m] # 0 /\ bmem[m] # cid[m] /\ phase[m] \in {"stable", "joined"} /\ pend[m] = NoReq
  /\ cid' = [cid EXCEPT ![m] = 0]
  /\ ack' = [ack EXCEPT ![m] = NoAck]
  /\ got' = [got EXCEPT ![m] = {}]
  /\ phase' = [phase EXCEPT ![m] = "stable"]
  /\ drain' = [drain EXCEPT ![m] = [p \in Parts |-> @[p] \cup Torn(m, p)]]
  /\ era' = [era EXCEPT ![m] = [p \in Parts |-> DeadEra(@[p].id)]]
  /\ UNCHANGED <<broker, ids, cgen, closing, pend, run, orphans, settled, budget>>

\* SIGKILL plus restart: all memory is gone; it rejoins once the broker expires it.
Crash(m) ==
  /\ cid[m] # 0 /\ crashed < MaxCrash
  /\ crashed' = crashed + 1
  /\ cid' = [cid EXCEPT ![m] = 0]
  /\ ack' = [ack EXCEPT ![m] = NoAck]
  /\ got' = [got EXCEPT ![m] = {}]
  /\ phase' = [phase EXCEPT ![m] = "stable"]
  /\ closing' = [closing EXCEPT ![m] = FALSE]
  /\ era' = [era EXCEPT ![m] = [p \in Parts |-> DeadEra(@[p].id)]]
  /\ drain' = [drain EXCEPT ![m] = [p \in Parts |-> {}]]
  /\ pend' = [pend EXCEPT ![m] = NoReq]
  /\ orphans' = IF pend[m] # NoReq /\ pend[m].res = "sent"
                THEN orphans \cup {pend[m]} ELSE orphans
  /\ run' = {h \in run : h.m # m}
  /\ UNCHANGED <<broker, ids, cgen, settled, expired, timeouts, shutdowns>>

\* Run's ctx is cancelled: every live era drains (RevokeFinish commits each).
ShutdownStart(m) ==
  /\ cid[m] # 0 /\ ~closing[m] /\ shutdowns < MaxShutdown
  /\ shutdowns' = shutdowns + 1
  /\ closing' = [closing EXCEPT ![m] = TRUE]
  /\ era' = [era EXCEPT ![m] = [p \in Parts |->
               IF @[p].st = "live" THEN [@[p] EXCEPT !.st = "draining"] ELSE @[p]]]
  /\ UNCHANGED <<broker, cid, ids, cgen, got, ack, phase, pend, drain, run, orphans, settled,
                 expired, crashed, timeouts>>

\* Drained and committed: LeaveGroup frees the partitions and Run returns. Handlers still
\* running then (from lost eras) count as abandoned.
Leave(m) ==
  /\ closing[m] /\ phase[m] # "cb" /\ pend[m] = NoReq
  /\ \A p \in Parts : era[m][p].st # "draining"
  /\ bmem' = [bmem EXCEPT ![m] = IF @ = cid[m] THEN 0 ELSE @]
  /\ asg' = [p \in Parts |-> IF asg[p] = m /\ bmem[m] = cid[m] THEN None ELSE asg[p]]
  /\ cid' = [cid EXCEPT ![m] = 0]
  /\ ack' = [ack EXCEPT ![m] = NoAck]
  /\ got' = [got EXCEPT ![m] = {}]
  /\ phase' = [phase EXCEPT ![m] = "stable"]
  /\ closing' = [closing EXCEPT ![m] = FALSE]
  /\ run' = {IF h.m = m THEN [h EXCEPT !.stuck = TRUE] ELSE h : h \in run}
  /\ drain' = [drain EXCEPT ![m] = [p \in Parts |-> {}]]
  /\ UNCHANGED <<gen, ckpt, hi, rewound, ids, cgen, era, pend, orphans, settled, budget>>

----------------------------------------------------------------------------
(* Records: admission, lanes, settle *)

Admit(m, p) ==
  LET e == era[m][p] IN
  /\ e.st = "live" /\ Len(e.win) < W /\ e.base + Len(e.win) < N
  /\ era' = [era EXCEPT ![m][p].win = Append(@, "q")]
  /\ UNCHANGED <<broker, group, pend, drain, run, orphans, settled, budget>>

\* An era starts lanes only once the draining set is empty.
OlderIdle(m, p, i) ==
  IF BrokenChain THEN \A x \in drain[m][p] : x[1] # i - 1 ELSE drain[m][p] = {}

Start(m, p, j) ==
  LET e == era[m][p]
      o == e.base + j - 1 IN
  /\ e.st = "live" /\ j \in 1..Len(e.win) /\ e.win[j] = "q"
  /\ \A k \in 1..(j - 1) : Key(e.base + k - 1) = Key(o) => e.win[k] = "ok"
  /\ OlderIdle(m, p, e.id)
  /\ era' = [era EXCEPT ![m][p].win[j] = "run"]
  /\ run' = run \cup {[m |-> m, p |-> p, off |-> o, era |-> e.id, stuck |-> FALSE]}
  /\ UNCHANGED <<broker, group, pend, drain, orphans, settled, budget>>

\* The handler returned nil, or retries ran out and the DLQ acked. Retries and the DLQ
\* produce run in the same child, so until then the record just stays in `run`.
\* A late or abandoned completion is dropped.
Settle(h) ==
  LET e == era[h.m][h.p] IN
  /\ run' = run \ {h}
  /\ settled' = settled \cup {<<h.p, h.off>>}
  /\ IF ~h.stuck /\ e.id = h.era /\ e.st \in {"live", "draining"}
     THEN era' = [era EXCEPT ![h.m][h.p].win[h.off - e.base + 1] = "ok"]
     ELSE UNCHANGED era
  /\ drain' = Leaves(run', h)
  /\ UNCHANGED <<broker, group, pend, orphans, budget>>

\* DrainTimeout on a draining or dead era (also bounds the next era's wait).
Abandon(h) ==
  /\ ~h.stuck
  /\ era[h.m][h.p].st # "live" \/ era[h.m][h.p].id # h.era
  /\ run' = (run \ {h}) \cup {[h EXCEPT !.stuck = TRUE]}
  /\ drain' = Leaves(run', h)
  /\ UNCHANGED <<broker, group, era, pend, orphans, settled, budget>>

----------------------------------------------------------------------------
(* Commit *)

Commit(m, p) ==
  LET e == era[m][p] IN
  /\ pend[m] = NoReq /\ cid[m] # 0
  /\ e.st \in {"live", "draining"} /\ Prefix(e.win) > 0
  /\ AckGate => ack[m] = <<cid[m], cgen[m]>>
  /\ Send(m, Req(m, p, e.base + Prefix(e.win), e.id))
  /\ UNCHANGED <<broker, group, era, drain, run, settled, budget>>

Accepts(r) == ~Fence \/ (bmem[r.m] = r.id /\ gen = r.gen)

BrokerWrite(r) ==
  IF Accepts(r)
  THEN /\ ckpt' = [ckpt EXCEPT ![r.p] = r.off]
       /\ hi' = [hi EXCEPT ![r.p] = IF r.off > @ THEN r.off ELSE @]
       /\ rewound' = rewound \cup
            (IF r.off >= ckpt[r.p] THEN {}
             ELSE IF r.m = asg[r.p] THEN {"back"} ELSE {"back", "oldOwner"})
  ELSE UNCHANGED <<ckpt, hi, rewound>>

Apply(m) ==
  /\ pend[m] # NoReq /\ pend[m].res = "sent"
  /\ BrokerWrite(pend[m])
  /\ pend' = [pend EXCEPT ![m].res = IF Accepts(pend[m]) THEN "ok" ELSE "no"]
  /\ UNCHANGED <<gen, bmem, asg, group, era, drain, run, orphans, settled, budget>>

\* A request the client gave up on still reaches the broker.
ApplyOrphan(r) ==
  /\ BrokerWrite(r)
  /\ orphans' = orphans \ {r}
  /\ UNCHANGED <<gen, bmem, asg, group, era, pend, drain, run, settled, budget>>

Reply(m) ==
  LET r == pend[m] IN
  /\ r # NoReq /\ r.res # "sent"
  /\ pend' = [pend EXCEPT ![m] = NoReq]
  /\ IF r.res = "ok" /\ era[m][r.p].st = "live" /\ era[m][r.p].id = r.era
     THEN era' = [era EXCEPT ![m][r.p].base = r.off,
                             ![m][r.p].win = SubSeq(@, r.off - era[m][r.p].base + 1, Len(@))]
     ELSE UNCHANGED era
  /\ UNCHANGED <<broker, group, drain, run, orphans, settled, budget>>

\* Timeout: before the broker applied it, or apply-then-reply-lost.
Timeout(m) ==
  /\ pend[m] # NoReq /\ timeouts < MaxTimeout
  /\ timeouts' = timeouts + 1
  /\ pend' = [pend EXCEPT ![m] = NoReq]
  /\ orphans' = IF pend[m].res = "sent" THEN orphans \cup {pend[m]} ELSE orphans
  /\ UNCHANGED <<broker, group, era, drain, run, settled, expired, crashed, shutdowns>>

----------------------------------------------------------------------------
Next ==
  \/ NewGeneration
  \/ \E m \in Members :
       \/ Rejoin(m) \/ Expire(m) \/ JoinResp(m) \/ Sync(m) \/ Assigned(m) \/ Lost(m)
       \/ Crash(m) \/ ShutdownStart(m) \/ Leave(m)
       \/ Apply(m) \/ Reply(m) \/ Timeout(m)
       \/ \E p \in Parts :
            \/ RevokeFinish(m, p) \/ Admit(m, p) \/ Commit(m, p)
            \/ \E j \in 1..W : Start(m, p, j)
  \/ \E h \in run : Settle(h) \/ Abandon(h)
  \/ \E r \in orphans : ApplyOrphan(r)

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Members)

----------------------------------------------------------------------------
(* Invariants *)

Settled(p, n) == \A o \in 0..(n - 1) : <<p, o>> \in settled

\* No commit request, in flight or timed out, covers an unsettled record.
NoCommitPastUnsettled ==
  \A r \in orphans \cup {pend[m] : m \in {x \in Members : pend[x] # NoReq}} : Settled(r.p, r.off)

\* Everything below the broker checkpoint was handled or DLQ-acked.
CommittedImpliesSettled == \A p \in Parts : Settled(p, ckpt[p])

\* Design guarantee 9, per member, across eras; abandoned handlers are exempt.
SameKeyOneAtATimeInOffsetOrder ==
  /\ \A a, b \in run :
       (a # b /\ a.m = b.m /\ a.p = b.p /\ ~a.stuck /\ ~b.stuck) => Key(a.off) # Key(b.off)
  /\ \A m \in Members, p \in Parts :
       LET e == era[m][p] IN
       \A i, j \in 1..Len(e.win) :
         (i < j /\ Key(e.base + i - 1) = Key(e.base + j - 1) /\ e.win[j] # "q") => e.win[i] = "ok"

RECURSIVE Retained(_)
Retained(s) == IF s = {} THEN 0
               ELSE LET x == CHOOSE y \in s : TRUE IN x[2] + Retained(s \ {x})

\* Queued ledger per partition: the current era plus anything draining eras still hold.
\* Dead eras' surviving children (handler or DLQ settle, up to W per era) are not counted.
LedgerBound == \A m \in Members, p \in Parts :
                 Len(era[m][p].win) + Retained(drain[m][p]) <= W

\* The draining set holds exactly the dead eras that still have a live handler.
ChainSetExact == \A m \in Members, p \in Parts :
  {x[1] : x \in drain[m][p]} =
    {h.era : h \in {g \in run : /\ g.m = m /\ g.p = p /\ ~g.stuck
                               /\ (g.era # era[m][p].id \/ era[m][p].st = "dead")}}

\* A member that is no longer the assigned owner never lowers the checkpoint.
NoOldOwnerRewind == "oldOwner" \notin rewound

\* Stronger: no commit at all lowers it.
CheckpointMonotonic == rewound = {}

\* Crash replay: nothing running is W or more past the broker checkpoint.
ReplayBound == \A h \in run : h.off < ckpt[h.p] + W

\* What survives a late own commit: the bound measured from the highest checkpoint.
ReplayBoundFromHigh == \A h \in run : h.off < hi[h.p] + W
=============================================================================
