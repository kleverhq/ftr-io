# Development

Install Docker and the Dev Container CLI on the host. Open this directory as a dev container or run commands from the worktree root.

```sh
./dev just
./dev just ci
```

The pull request workflow runs the same `just ci` recipe. It checks formatting, runs Clippy and tests, and builds the library documentation.

After a container configuration change, use `./dev --recreate just ci`.
