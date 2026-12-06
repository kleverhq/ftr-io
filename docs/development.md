# Development

Install Docker on the host. Run `./dev` from the worktree to build and use the development image. The IDE dev container uses the same Dockerfile. Use `./dev` for linked worktrees so the container can access their Git metadata.

```sh
./dev just
./dev just ci
```

The pull request workflow builds the same Dockerfile, caches its layers in GitHub Actions, and runs `just ci` in the resulting image. That recipe checks formatting and runs Clippy for the library and both Rust tool crates. It runs all Rust tests and external compatibility checks, builds the library documentation, and verifies all benchmark smoke scenarios and HTML generation. Run `./dev just test` to run the test suite by itself. The image includes JDK 21 for the [compatibility checks](compatibility.md).

After a container configuration change, use `./dev --recreate just ci`.

## Releases

Update the package version, the lockfiles, and `CHANGELOG.md` in one pull request. Run `./dev just release-check` to validate the release metadata and check the package without publishing it.

Run the full CI suite in the pull request. After it passes and the pull request merges, tag its commit as `vX.Y.Z` and push the tag. The release workflow checks that the tag matches the package version and points to a commit on `main`. It publishes the package to crates.io in the development container. The next job creates the GitHub Release from that version's changelog entry.

Set `CRATES_IO_TOKEN` as a GitHub Actions repository secret. Use a crates.io token with permission to publish the crate. If the crate has been published and GitHub Release creation fails, rerun only the failed job.
