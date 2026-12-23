- **A turn's large events reach the record.** An event too big for one record
  batch, such as a long reply or a tool's whole output, now reaches control
  whole and in its place, sent in parts. Before, an event over about 1.5 MB
  was left out with only a line in the runner's log, on any runner, and one
  over a proxy's body limit held back the rest of its turn's record. When
  control is busy taking other large events, a turn still finishes on time and
  its record follows a little later. A turn that cannot start because a proxy
  refused its session's earlier turns as too large, or because control had no
  room for them, now says which.
  Still left out for their size: an event over 16 MiB, which a
  `record.left_out` in its place names with its kind and size; and every event
  over about 1.5 MB of a runner older than this release, as before. Behind a
  proxy whose limit is under about 350 KB, an event larger than that limit
  stays in the runner's outbox and holds back the rest of its turn's record.
  Behind a proxy with a body limit, turn changes now go in smaller packs too.
