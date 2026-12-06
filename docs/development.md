# Development

Install Docker on the host. Run `./dev` from the worktree to build and use the development image. The IDE dev container uses the same Dockerfile. Use `./dev` for linked worktrees so the container can access their Git metadata.

```sh
./dev just
./dev just ci
```

The pull request workflow builds the same Dockerfile, caches its layers in GitHub Actions, and runs `just ci` in the resulting image. That recipe checks formatting and runs Clippy for the library and both Rust tool crates. It runs all Rust tests and external compatibility checks, builds the library documentation, and verifies all benchmark smoke scenarios and HTML generation. Run `./dev just test` to run the test suite by itself. The image includes JDK 21 for the [compatibility checks](compatibility.md).

After a container configuration change, use `./dev --recreate just ci`.
