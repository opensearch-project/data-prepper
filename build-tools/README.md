# OsiDataPrepper

Do not commit to this package directly as it is a mirror of
CodeCommit. In order to set up codecommit,

**Note that you will need to set up git-remote-codecommit**

shell
```
ada credentials update --account=701817888140 --provider=isengard --role=Admin --once
git remote add codecommit codecommit::us-west-2://ModifiedDataPrepper
```

This directory along with brazil.ion have been manually added
during the original package sync.

The build may fail because the patches do not apply directly. In that
case, the patches must be updated.
