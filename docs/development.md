# Development

Install Docker on the host. Run `./dev` from the worktree to build and use the development image. The IDE dev container uses the same Dockerfile.

```sh
./dev just
./dev just ci
```

The pull request workflow runs the same `just ci` recipe. It checks formatting, runs Clippy and tests, and builds the library documentation.

After a container configuration change, use `./dev --recreate just ci`.
