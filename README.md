# simple-db

A simple database built on object storage.

## Features

- Write-ahead log commited to object storage
- Manifests updated with atomic compare-and-swap operations
- Log compaction into a log-structured merge-tree
- No external metadata database
