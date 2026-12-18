# Merge policy

boss-verify reads this file from the base branch, because `verifyDefaults.merge.policy` in
`.boss-skills.json` names it. Its judge decides each ask on a PR by these rules.

Dave decided on 18 December 2026 that every hummingbee-go PR merges on its own once verify passes it.
No area waits for a person.

## Rules

- Every ask may merge without a person once verify's review and the PR's checks pass.
- Never hold a PR for a person because of the area it changes, such as the public API, the outbox schema, CI workflows, release scripts, or dependency changes.
- A defect verify's review finds still blocks the PR until it is fixed, whatever the area.

## What still waits for a person

boss-verify keeps a few holds that no policy can lift:

- A change to verify's own policy, such as this file or `verifyDefaults` in `.boss-skills.json`.
- A change to the interface whose behaviour verify could not prove.
- An area capped after two escapes that came from High PRs in the same area.
- A head with no CI.

A person approves those with `boss pr approve <number>`.
