# Releasing Medusa

Releases are cut with `packaging/release.sh`. It sets the release version, adds the `debian/changelog` entry, then
tags and pushes the release branch. The release artifacts are only published once you create a GitHub release for that
tag: CI then runs the tests again and publishes, in this order:

* the Debian packages (Ubuntu jammy, noble, resolute; Debian bookworm, trixie, forky) to
  [Cloudsmith](https://cloudsmith.io/~thelastpickle/repos/medusa/packages/)
* the `k8ssandra/medusa:<version>` image (amd64, arm64) to [Docker Hub](https://hub.docker.com/r/k8ssandra/medusa/tags)
* the `cassandra-medusa` package to [PyPI](https://pypi.org/project/cassandra-medusa/#history)

`master` holds the next minor version (e.g. `0.32.0-dev`). Each minor release gets a release branch named after it,
without a prefix (e.g. `0.31`), which holds the next patch version (e.g. `0.31.2-dev`). Changes land on `master` first
and get cherry-picked onto the release branch. After each release, the changelog commits are forward-merged into
`master`.

## Prerequisites

* `origin` points at `thelastpickle/cassandra-medusa`, and you can push to `master` and the release branches.
  `release.sh` pushes to `origin`.
* Docker is running, and `docker-compose` is on your `PATH` (with Homebrew: `brew install docker-compose`).
  `release.sh` uses it to update `debian/changelog`.
* [bump2version](https://github.com/c4urself/bump2version): `pip3 install bump2version`
* [gh](https://cli.github.com/), to list the PRs that go into the changelog.
* A clean working tree: bump2version refuses to run with uncommitted changes. Untracked files are fine.

## Minor release

### Preliminary steps

Set the Major.minor coordinates of the version we are about to release:
```shell
export RELEASED_MAJOR_MINOR=0.32
```

Check out `master` and make sure it's up to date:
```shell
git checkout master
git pull origin master
cat VERSION  # 0.32.0-dev
```

### Update the changelog

Add a section at the top of `CHANGELOG.md` with one line per PR merged into `master` since the previous minor release.
This prints them in the right format (replace `v0.31.0` with the previous minor release's tag):
```shell
gh pr list --base master --state merged --limit 200 \
  --search "merged:>=$(git log -1 --format=%cs v0.31.0)" \
  --json number,title,author,mergedAt \
  --jq 'sort_by(.mergedAt) | reverse | .[] | "- \(.title) (#\(.number)) (@\(.author.login | sub("^app/"; "")))"'
```

Drop any PR that `CHANGELOG.md` already lists: the list starts on the day of the previous minor release, and patch
releases ship PRs from `master` too.

The diff should look like this:
```diff
 ## Change Log
 
+### 0.32.0 (2026-12-02) 16:00 +00:00
+
+- Add --remote and --fqdn placement to single-node restore docs (#1071) (@Fusilladin)
+- Faster integration tests (#1090) (@rzvoncek)
+
 ### 0.31.1 (2026-10-30) 16:00 +00:00
```

Commit and push:
```shell
git add CHANGELOG.md
git commit -m "Update CHANGELOG for ${RELEASED_MAJOR_MINOR?}.0 release"
git push origin master
```

Cancel the CI run this triggers in [the Actions tab](https://github.com/thelastpickle/cassandra-medusa/actions).

### Run the release script

```shell
(cd packaging && ./release.sh)
```

Started from `master`, the script:

1. creates the `0.32` release branch and switches to it;
2. commits `Release 0.32.0`, which sets the version in `VERSION`, `pyproject.toml` and `.bumpversion.cfg`;
3. prints the heading of the newest `CHANGELOG.md` section and asks if the changelog is up to date: answer `y`;
4. adds the release to `debian/changelog` and commits `Update changelog for release 0.32.0`;
5. tags that commit `v0.32.0`, then pushes the branch and the tag;
6. switches back to `master` and commits `Bump version: 0.32.0-dev → 0.33.0-dev`, without pushing it.

### Create the release in GitHub

Go to the [New Release](https://github.com/thelastpickle/cassandra-medusa/releases/new) page.

- click on "Choose a tag" and select the tag the script pushed, e.g. `v0.32.0`.
- for the release title, use the name of the tag, e.g. "v0.32.0".
- for the description, copy this version's lines from `CHANGELOG.md`, without the heading.

Click on "Publish release".

### Wait for the release build

Publishing the release starts a `release` run of the
[Build, test and Release](https://github.com/thelastpickle/cassandra-medusa/actions/workflows/ci.yml) workflow. Its
publish jobs only start once all its tests pass.

The script's push to the release branch started another run on the same commit, on the release branch. Cancel it to
free up the runners.

When the `release` run is green, check that `0.32.0` is on [PyPI](https://pypi.org/project/cassandra-medusa/#history),
[Docker Hub](https://hub.docker.com/r/k8ssandra/medusa/tags) and
[Cloudsmith](https://cloudsmith.io/~thelastpickle/repos/medusa/packages/).

### Prepare the release branch for the next patch release

`release.sh` leaves the new release branch at `0.32.0`. Bump it to `0.32.1-dev`, otherwise the next patch release
would try to release `0.32.0` again:
```shell
git checkout ${RELEASED_MAJOR_MINOR?}
bump2version patch
```

This commits `Bump version: 0.32.0 → 0.32.1-dev`.

### Update the master branch

Update `master`. `--rebase` replays the script's unpushed version bump on top of anything merged in the meantime:
```shell
git checkout master
git pull --rebase origin master
```

List the changelog commits to bring over. For a minor release, that's only `Update changelog for release 0.32.0`,
since the `CHANGELOG.md` update is on `master` already:
```shell
git log --oneline --reverse master..${RELEASED_MAJOR_MINOR?} -- CHANGELOG.md debian/changelog
```

Merge with the "ours" strategy (none of the changes are applied), then cherry-pick the commits from that list, as well
as any fixes you had to make on the release branch:
```shell
git merge ${RELEASED_MAJOR_MINOR?} -s ours
git cherry-pick -n <SHA1>  # once per commit, oldest first
```

**DO NOT** cherry-pick the `Release 0.32.0` or `Bump version` commits: `master` keeps its own version.

Amend the merge commit with your cherry-picks, then push both branches:
```shell
git commit --amend --no-edit
git push origin master ${RELEASED_MAJOR_MINOR?} --atomic
```

## Patch release

### Preliminary steps

Create these environment variables:

- the Major.minor coordinates of the release branch:
    ```shell
    export RELEASED_MAJOR_MINOR=0.31
    ```
- the full coordinates of the version we are about to release:
    ```shell
    export RELEASED_FULL=0.31.2
    ```

Make sure `master` and the release branch are up to date, and switch to the release branch:
```shell
git checkout master
git pull origin master

git checkout ${RELEASED_MAJOR_MINOR?}
git pull origin ${RELEASED_MAJOR_MINOR?}
cat VERSION  # 0.31.2-dev
```

If `VERSION` shows the previous release instead (e.g. `0.31.1`), run `bump2version patch` first, or `release.sh` will
try to release that version again.

### Cherry-pick the changes from master

Pick the commits to release from `master`, oldest first:
```shell
git cherry-pick <SHA1...>
```

Note that we don't use the `-n` option here, we want to keep them as individual commits.

### Update the changelog

Add a section at the top of `CHANGELOG.md` with one line per cherry-picked PR, in the format of the other entries:
`- <PR title> (#<PR number>) (@<author's GitHub login>)`.

The diff should look like this:
```diff
 ## Change Log
 
+### 0.31.2 (2026-12-09) 16:00 +00:00
+
+- Bump pyasn1 and dnspython (CVE fixes) (#1068) (@gmanojDS)
+
 ### 0.31.1 (2026-10-30) 16:00 +00:00
```

Commit and push:
```shell
git add CHANGELOG.md
git commit -m "Update CHANGELOG for ${RELEASED_FULL?} release"
git push origin ${RELEASED_MAJOR_MINOR?}
```

### Run the release script

```shell
(cd packaging && ./release.sh)
```

Started from a release branch, the script:

1. commits `Release 0.31.2`, which sets the version in `VERSION`, `pyproject.toml` and `.bumpversion.cfg`;
2. prints the heading of the newest `CHANGELOG.md` section and asks if the changelog is up to date: answer `y`;
3. adds the release to `debian/changelog` and commits `Update changelog for release 0.31.2`;
4. tags that commit `v0.31.2`, then pushes the branch and the tag;
5. commits `Bump version: 0.31.2 → 0.31.3-dev` on the release branch, without pushing it.

### Create the release in GitHub

Go to the [New Release](https://github.com/thelastpickle/cassandra-medusa/releases/new) page.

- click on "Choose a tag" and select the tag the script pushed, e.g. `v0.31.2`.
- for the release title, use the name of the tag, e.g. "v0.31.2".
- for the description, copy this version's lines from `CHANGELOG.md`, without the heading.

Click on "Publish release".

### Wait for the release build

Publishing the release starts a `release` run of the
[Build, test and Release](https://github.com/thelastpickle/cassandra-medusa/actions/workflows/ci.yml) workflow. Its
publish jobs only start once all its tests pass.

Your push and the script's push to the release branch started two more runs, on code the `release` run tests anyway.
Cancel them to free up runners.

When the `release` run is green, check that `0.31.2` is on [PyPI](https://pypi.org/project/cassandra-medusa/#history),
[Docker Hub](https://hub.docker.com/r/k8ssandra/medusa/tags) and
[Cloudsmith](https://cloudsmith.io/~thelastpickle/repos/medusa/packages/).

### Update the master branch

```shell
git checkout master
git pull origin master
```

List the changelog commits to bring over: your `Update CHANGELOG for 0.31.2 release` and the script's
`Update changelog for release 0.31.2`:
```shell
git log --oneline --reverse master..${RELEASED_MAJOR_MINOR?} -- CHANGELOG.md debian/changelog
```

Merge with the "ours" strategy (none of the changes are applied), then cherry-pick the commits from that list, as well
as any fixes you had to make on the release branch. If one conflicts with `master`, fix it and `git add` the file:
```shell
git merge ${RELEASED_MAJOR_MINOR?} -s ours
git cherry-pick -n <SHA1>  # once per commit, oldest first
```

**DO NOT** cherry-pick the changes you cherry-picked from `master` (they are already there).
**DO NOT** cherry-pick the `Release 0.31.2` or `Bump version` commits: `master` keeps its own version.

Amend the merge commit with your cherry-picks, then push both branches. This also pushes the script's version bump on
the release branch:
```shell
git commit --amend --no-edit
git push origin master ${RELEASED_MAJOR_MINOR?} --atomic
```
