# Docker Sandbox

An optional Linux environment for working on urdr: a
[Docker Sandbox](https://docs.docker.com/ai/sandboxes/) with its own Docker
Engine. Its kit runs `mise bootstrap` here, which installs the tools in the
repository's `mise.toml`, a C toolchain and the FoundationDB client.

Create it once, in the main checkout. Name the directory that holds your
worktrees too, so that one sandbox serves them all:

```sh
sbx policy init balanced   # once per machine; the default for every sandbox
sbx create --name urdr --page-size 4k -e MISE_TRUSTED_CONFIG_PATHS=/ \
    --kit docker.io/sbx/mise --kit ./tools/sbx --kit-arg "checkout=$PWD" claude . /path/to/worktrees
```

`fdbserver` needs `--page-size 4k`: it aborts on the 16k pages that a Mac's
sandboxes use by default.

Then use it from any mounted checkout:

```sh
sbx exec -it -w "$PWD" urdr bash   # open a shell, and run mise tasks there
sbx run --name urdr -w "$PWD"      # start Claude Code
sbx stop urdr                      # free its memory and keep its files
sbx rm urdr                        # delete it with its caches and images
```

The mounted directories are writable, so the sandbox can change Git hooks and
configuration that Git on the host then uses. `admin/web/node_modules` holds
native packages for one platform: delete it when switching between a Mac and the
sandbox.
