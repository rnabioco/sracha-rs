# Changelog fragments

Each pull request with a user-visible change adds one file here instead of
editing `CHANGELOG.md`: `<PR number>.<type>.md`, where type is `feature`,
`performance`, `fix` or `maintenance`.

Write one to three sentences; the commit body carries the detail. To thank
someone, add `+<handle>.thanks.md` containing `@handle` and the issue number.

```bash
pixi run changelog-draft                    # preview the next release
pixi run changelog --version 0.14.0         # at release time: write and delete
```
