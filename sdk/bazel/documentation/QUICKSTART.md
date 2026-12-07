# Quickstart

This page is the short version of the [README](README.md). It lists the
commands you'll need most often, each with a few words on what it does, and
leaves the longer explanations to the README. Run every command from `sdk/`.
That's the root of the Bazel workspace, and several commands here, such as
`rm -rf .bazel-cache` and `dev-env/bin/dpm-sdk-head`, use paths relative to it.

## First setup

Download bazelisk from
[github](https://github.com/bazelbuild/bazelisk/releases) and place it in 
`PATH` or call it by absolute name.

```sh
# Every OS: the sources
git clone https://github.com/digital-asset/daml.git
cd daml/sdk

# Linux (bazelisk-linux-arm64 on ARM; any folder on PATH works)
curl -fL --create-dirs -o ~/.local/bin/bazelisk https://github.com/bazelbuild/bazelisk/releases/latest/download/bazelisk-linux-amd64
chmod +x ~/.local/bin/bazelisk

# macOS (the Command Line Tools provide the macOS SDK)
xcode-select --install
brew install bazelisk

# Windows, in PowerShell, in this order, the first line as admin; then open a new terminal
Set-ItemProperty -Path 'HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem' -Name LongPathsEnabled -Type DWord -Value 1
Invoke-WebRequest https://github.com/bazelbuild/bazelisk/releases/latest/download/bazelisk-windows-amd64.exe -OutFile <folder on PATH>\bazelisk.exe
Add-Content .bazelrc.local 'startup --output_base=C:/b'
powershell -ExecutionPolicy Bypass -File setup-windows.ps1

# Every OS: the pre-commit hook, which runs the fast checks before each commit (variants under Git hook)
bazelisk run //:setup_git_hooks
```

## Build and run

```sh
bazelisk build //...                              # Everything except targets tagged manual
bazelisk build //compiler/...                     # Everything under compiler/
bazelisk build //compiler/damlc                   # One target and what it depends on
bazelisk build //... --keep_going                 # Report every failure, not only the first
bazelisk build -c dbg //compiler/damlc            # Debug build; Haskell gets profiling
bazelisk run //compiler/damlc -- --help           # Build and run; arguments after -- go to damlc
bazelisk cquery //compiler/damlc --output=files   # Where the built files are
```

## Test

Most commands below take a test's label, written here as `<test>`. A label is
`//`, then the package path below `sdk/`, a colon, and the target name.
`//compiler/damlc/tests:damlc-cliparser`, for example, is the `damlc-cliparser`
test in `sdk/compiler/damlc/tests`. When a test fails, Bazel prints its output
for you, and it keeps the full log of every test's last run in `bazel-testlogs`
under the same path: `bazel-testlogs/compiler/damlc/tests/damlc-cliparser/test.log`.

```sh
bazelisk test //...                                       # Every test
bazelisk test //compiler/damlc/tests/...                  # Every test under a directory
bazelisk test <test> --test_output=streamed               # Live output; runs tests one at a time
bazelisk test <test> --nocache_test_results               # Run again, although it passed before
bazelisk test <test> --runs_per_test=20                   # Hunt a flaky test
bazelisk test //... --test_tag_filters=-dev-canton-test   # Skip tests with a tag
bazelisk query 'tests(//compiler/...)'                    # List the tests under a directory
```

## Checks

```sh
bazelisk test //bazel/checks                    # Every check
bazelisk test //bazel/checks:fast               # All but HLint and Vale, the two slowest
bazelisk test //bazel/checks/hlint:hlint_test   # One check: //bazel/checks/<name>:<name>_test
```

The checks only report what they find; they never change your files. To fix
what a check found, run its command from the block below, which rewrites the
affected files in place. Akka, HLint and Vale have no such command, so you fix
what they report by hand. Each check's page in
[`bazel/checks/`](../checks/checks.md) says what it looks for.

```sh
bazelisk run //bazel/checks/buildifier:update
bazelisk run //bazel/checks/copyright -- update
bazelisk run //bazel/checks/google-java-format -- update
bazelisk run //bazel/checks/platform-independence -- update
bazelisk run //bazel/checks/pnpm -- update
bazelisk run //bazel/checks/prettier -- update
bazelisk run //bazel/checks/scalafmt -- update
bazelisk run //bazel/checks/security-evidence -- update
```

## Git hook

```sh
bazelisk run //:setup_git_hooks                  # Install the pre-commit hook with the fast checks
bazelisk run //:setup_git_hooks -- full          # Install it with every check
bazelisk run //:setup_git_hooks -- update full   # Switch an installed hook to every check (or fast)
bazelisk run //:setup_git_hooks -- remove        # Remove it
git commit --no-verify                           # Commit once without it
```

## Editor

```sh
bazelisk run //:setup_vscode                      # VS Code, with the Haskell extension
bazelisk run //:setup_vim                         # Vim and Neovim, through a project exrc file
bazelisk run //:setup_emacs                       # Emacs, for both lsp-mode and eglot
bazelisk run //:setup_intellij                    # IntelliJ IDEA, with the Haskell LSP plugin
bazelisk run //:setup_ide                         # Any other LSP editor; prints where the server is
bazelisk run //:setup_vscode -- --remove          # Undo a setup; works for all four editors
bazelisk build //compiler/damlc:damlc@ghci@bios   # Warm up before starting the editor
```

## Local SDK

```sh
dev-env/bin/dpm-sdk-head               # Build every component, install as SDK 0.0.0 in ~/.dpm
dev-env/bin/dpm-sdk-head --damlc       # Only damlc; there is one such flag per component
dev-env/bin/dpm-sdk-head --skip-jars   # Skip the jars for the local Maven cache
dev-env/bin/dpm-sdk-head --profiling   # Haskell executables with profiling
dev-env/bin/dpm-sdk-head --nuke        # Remove ~/.dpm first
dev-env/bin/dpm-sdk-head --help        # Every option and component
```

## Lockfiles

Several of the build's dependency lists are pinned in lockfiles checked into the
repository so every machine, CI included, resolves exactly the same versions.
When you change a dependency, run the command for its lockfile and commit the
rewritten file together with your change. The comment on each line names the
file that command rewrites.

```sh
bazelisk mod deps --lockfile_mode=update            # MODULE.bazel.lock
REPIN=1 bazelisk run @maven//:pin                   # maven_install_2.13.json
bazelisk run @scalafmt//:pin                        # bazel/checks/scalafmt/scalafmt_install.json
bazelisk run @stackage-unpinned//:pin               # stackage_snapshot.json, or the _windows one on Windows
bazelisk run @hlint_stackage-unpinned//:pin         # bazel/haskell/hlint_snapshot.json
bazelisk run //bazel/checks/pnpm -- update          # Every pnpm-lock.yaml
bazelisk run //bazel/haskell/ghc:ghc_packages.pin   # This machine's bazel/haskell/ghc/pin/*.lock.json
```

## Caches

```sh
bazelisk build //... --noremote_accept_cached   # Build without reading the remote cache
bazelisk clean                                  # Delete build outputs; both caches stay
bazelisk clean --expunge                        # Delete the whole output base
rm -rf .bazel-cache                             # Delete the repository and disk caches
bazelisk info output_base                       # Where the output base is
bazelisk shutdown                               # Stop the Bazel server
```

Both caches live in `sdk/.bazel-cache` by default so each clone of the
repository fills its own. To share them between clones, move them out of the
checkout with lines like these in `sdk/.bazelrc.local`, your personal settings
file, which Git ignores. Use absolute paths because Bazel resolves relative ones
from wherever you run it. Keep the first word of each line as it is, too: a
`build` line always wins over a `common` one so the disk cache line must start
with `build` to override the one in `.bazelrc`. Each clone still needs its own
output base because two clones can't share one.

```
startup --output_base=/home/you/daml_build/daml-main/output_base
build --disk_cache=/home/you/daml_build/disk_cache
common --repository_cache=/home/you/daml_build/repository_cache
```

## Debugging

```sh
bazelisk build <target> -s                                             # Print each command as Bazel runs it
bazelisk build <target> --sandbox_debug                                # Keep the sandbox of a failing action
bazelisk build <target> --explain=explain.log --verbose_explanations   # Why actions ran again
bazelisk aquery <target>                                               # The target's actions, with their command lines
bazelisk info server_log                                               # Path of Bazel's own log
```
