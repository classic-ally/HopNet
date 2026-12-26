// The engine's two lanes: FETCH-PROGRESS and REPAIR-PROGRESS.
//
// storage_policy.qnt models ONE chunk, so it cannot see the work of one
// chunk holding up another's. This model is only about that: a node with a
// queue of blobs to fetch and a queue of chunks to repair, both refilled at
// will by the environment, and the transfer slots they run on. What a
// transfer carries, and whether it succeeds, is not modeled: "progress"
// is that waiting work gets its turn.
//
// One step is one unit of time. Every transfer ends within DEADLINE steps
// (the engine's 30 s fetch deadline), when the environment chooses; a
// repair is REPAIR_FETCHES transfers one after another. The scheduler is
// deterministic and eager: a slot that is free and wanted is used in the
// same step.
//
// TWO_LANES = true is the engine (hopnet-storage/src/engine/mod.rs).
// TWO_LANES = false is the loop it replaced, which took repairs first and
// ran them inline; it must violate fetchProgress (2026-12-25: a Synology
// with ~85k repairs due stopped fetching for good).

module engine_lanes {
  const TWO_LANES: bool
  // Transfer slots of the fetch lane.
  const PULL_SLOTS: int
  // Steps a transfer may take at most.
  const DEADLINE: int
  // Transfers one repair makes, one at a time (K shards).
  const REPAIR_FETCHES: int

  // Work waiting. Two is as good as many: the environment refills.
  pure val QUEUE = 2

  var pullsWaiting: int
  var repairsWaiting: int
  // Age of each fetch running, by slot; -1 = free.
  var pulls: int -> int
  // The repair running: transfers left (0 = none) and the current one's age.
  var repairLeft: int
  var repairAge: int
  // Held back for space: no fetch starts, running ones finish.
  var paused: bool
  // Steps in a row a fetch (a repair) has waited without one starting.
  var fetchWait: int
  var repairWait: int

  pure val SLOTS = 0.to(PULL_SLOTS - 1)

  // A full set of slots, each at most one deadline from being free.
  pure val FETCH_BOUND = DEADLINE
  // The repair running, at its slowest.
  pure val REPAIR_BOUND = DEADLINE * REPAIR_FETCHES

  action init = all {
    pullsWaiting' = 0,
    repairsWaiting' = 0,
    pulls' = SLOTS.mapBy(_ => -1),
    repairLeft' = 0,
    repairAge' = 0,
    paused' = false,
    fetchWait' = 0,
    repairWait' = 0,
  }

  // Everything the environment decides in a step: new work in either queue,
  // the space pause, which running fetches end, and whether the repair's
  // transfer does. A transfer at its deadline ends whatever it says.
  action advance(
    newPulls: int,
    newRepairs: int,
    nowPaused: bool,
    ending: Set[int],
    repairEnds: bool
  ): bool = {
    val ran = pulls.keys().mapBy(s =>
      if (pulls.get(s) == -1) -1
      else if (ending.contains(s) or pulls.get(s) + 1 >= DEADLINE) -1
      else pulls.get(s) + 1)
    val transferOver = repairEnds or repairAge + 1 >= DEADLINE
    val left = if (repairLeft > 0 and transferOver) repairLeft - 1 else repairLeft
    val age = if (repairLeft == 0 or transferOver) 0 else repairAge + 1

    val pullQueue = min2(QUEUE, pullsWaiting + newPulls)
    val repairQueue = min2(QUEUE, repairsWaiting + newRepairs)

    // The repair lane: the next one starts as soon as none runs.
    val startRepair = left == 0 and repairQueue > 0
    val repairing = left > 0 or startRepair

    // The fetch lane: every free slot takes a waiting fetch, unless held
    // back for space. The old loop started none while a repair ran.
    val free = SLOTS.filter(s => ran.get(s) == -1)
    val mayFetch = not(nowPaused) and (TWO_LANES or not(repairing))
    val starting = if (mayFetch) min2(free.size(), pullQueue) else 0
    val started = free.filter(s => free.filter(o => o < s).size() < starting)

    all {
      pulls' = SLOTS.mapBy(s => if (started.contains(s)) 0 else ran.get(s)),
      pullsWaiting' = pullQueue - starting,
      repairsWaiting' = if (startRepair) repairQueue - 1 else repairQueue,
      repairLeft' = if (startRepair) REPAIR_FETCHES else left,
      repairAge' = if (startRepair) 0 else age,
      paused' = nowPaused,
      fetchWait' =
        if (pullQueue == 0 or nowPaused or starting > 0) 0 else fetchWait + 1,
      repairWait' = if (repairQueue == 0 or startRepair) 0 else repairWait + 1,
    }
  }

  pure def min2(a: int, b: int): int = if (a < b) a else b

  action step = {
    nondet newPulls = 0.to(QUEUE).oneOf()
    nondet newRepairs = 0.to(QUEUE).oneOf()
    nondet nowPaused = Set(true, false).oneOf()
    nondet ending = SLOTS.powerset().oneOf()
    nondet repairEnds = Set(true, false).oneOf()
    advance(newPulls, newRepairs, nowPaused, ending, repairEnds)
  }

  // FETCH-PROGRESS: while a fetch waits and the node is not held back for
  // space, one starts within a deadline, however long the repair queue.
  val fetchProgress = fetchWait < FETCH_BOUND

  // REPAIR-PROGRESS: while a repair waits, one starts within the time of
  // the one running, however long the fetch queue.
  val repairProgress = repairWait < REPAIR_BOUND

  val progress = fetchProgress and repairProgress

  // Every state the inductive check starts from.
  val typed = and {
    pullsWaiting.in(0.to(QUEUE)),
    repairsWaiting.in(0.to(QUEUE)),
    pulls.in(SLOTS.setOfMaps((-1).to(DEADLINE - 1))),
    repairLeft.in(0.to(REPAIR_FETCHES)),
    repairAge.in(0.to(DEADLINE - 1)),
    paused.in(Set(true, false)),
    fetchWait.in(0.to(FETCH_BOUND)),
    repairWait.in(0.to(REPAIR_BOUND)),
  }

  // A repair only waits behind one that runs, and never longer than that
  // one has been running.
  val repairWaitsOnOne = repairWait > 0 implies and {
    repairLeft > 0,
    repairWait <= (REPAIR_FETCHES - repairLeft) * DEADLINE + repairAge,
  }

  // A fetch only waits behind a full set of slots, each taken at least as
  // long ago as it has waited.
  val fetchWaitsOnSlots = fetchWait > 0 implies
    SLOTS.forall(s => pulls.get(s) >= fetchWait)

  // Holds in every state reachable from any state it holds in, so checking
  // one step proves `progress` for runs of any length.
  val inductive = typed and repairWaitsOnOne and fetchWaitsOnSlots

  // Both queues topped up every step and every transfer at its deadline.
  action flood = advance(QUEUE, QUEUE, false, Set(), false)

  // Should: start fetches and repairs side by side with both queues full.
  run bothLanesRunTest =
    init.then(flood).expect(and {
      SLOTS.forall(s => pulls.get(s) == 0),
      repairLeft == REPAIR_FETCHES,
    })

  // Should: keep both promises through a long flood of slow work.
  run floodTest =
    init.then((4 * DEADLINE * REPAIR_FETCHES).reps(_ => flood.expect(progress)))

  // Should: start fetches again on the first step after a space pause.
  run pauseTest =
    init
      .then((2 * DEADLINE).reps(_ => advance(QUEUE, QUEUE, true, Set(), false)))
      .expect(SLOTS.forall(s => pulls.get(s) == -1))
      .then(flood)
      .expect(SLOTS.forall(s => pulls.get(s) == 0))
}

// The engine as it runs.
module lanes {
  import engine_lanes(
    TWO_LANES = true, PULL_SLOTS = 2, DEADLINE = 3, REPAIR_FETCHES = 2
  ).*
}

// The single loop it replaced. Should: starve fetches for as long as
// repairs keep coming, while repairs themselves progress.
module single_loop_neg {
  import engine_lanes(
    TWO_LANES = false, PULL_SLOTS = 2, DEADLINE = 3, REPAIR_FETCHES = 2
  ).*

  run starvesFetchesTest =
    init
      .then(20.reps(_ => flood))
      .expect(and { not(fetchProgress), fetchWait == 20, repairProgress })
}
