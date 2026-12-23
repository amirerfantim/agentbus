- **A runner behind a proxy with a body limit gets its turns' ends and
  records through.** A proxy such as nginx answers 413 to a body over its
  limit (1 MB by default). A turn's record now goes in smaller batches until
  they get through, and grows back to larger batches after a run of them goes
  through, so a limit that was raised is used again; a finish too big for the
  proxy goes again with its changes' diffs and contents left out, and marked
  as left out. Before, such a turn ended as lost, and every next turn of its
  session failed for up to 7 days.
  Not covered yet: a single changed file larger than the proxy's limit, since
  a file is uploaded whole, and a limit under about 350 KB. Raising the
  proxy's limit to 10 MB avoids most of these (nginx: `client_max_body_size`).
