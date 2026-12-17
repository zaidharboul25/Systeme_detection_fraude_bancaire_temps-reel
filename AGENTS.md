# Repository Rules

- Give complete file contents; never provide partial snippets or placeholders.
- Pin dependency and platform versions in one place. Never upgrade a version silently.
- Never put `is_fraud` or any label-derived column into model features. Models may use only features listed in `docs/features.md` that can be rebuilt in streaming from HBase `profils`.
- Never change frozen HDFS paths, topic names, or the Kafka JSON schema in `docs/schema.md`.
- Work step by step. After each step, provide the run commands and a concrete “done when” check with expected output, then stop and wait for the user's “next”.
- Back every claim of success with command output shown to the user. If a command fails, show its exact error; do not paper over it.
- Do not add unrequested extras. Keep comments short and use them only where the code is non-obvious.
- Commit at the end of each step with a clear commit message.
- Keep the RAM table in `infra/README.md` updated when a step changes the load.
