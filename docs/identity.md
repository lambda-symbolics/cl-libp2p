# Persistent node identities

Pass `:identity` to `make-node` or `with-node` to keep the same peer ID
across restarts. Omit it for a fresh in-memory key on every start.

Create a private directory outside the source tree, for example:

```sh
mkdir -m 700 "$HOME/.cl-libp2p"
```

```lisp
(let ((key (merge-pathnames ".cl-libp2p/node.key" (user-homedir-pathname))))
  (p2p:with-node (node :identity key)
    (p2p:peer-id node)))
```

On first use, the shim generates an Ed25519 key. On later starts it loads the
existing key. If the file is missing, a new key means a new peer ID. Check the
peer ID against the expected public ID before serving traffic if continuity is
required. An unreadable or malformed file causes an error instead of replacement.

## Provisioning and backup

- `(p2p:generate-identity destination)` creates a key before starting a node.
- `(p2p:export-identity source destination)` makes a private backup.
- `(p2p:import-identity source destination)` installs a validated backup.

Supply pathnames or filenames. Resolve relative names from the process working
directory. Each operation returns `destination` and fails if it already exists.
Import and export use the same binary libp2p Ed25519 private-key protobuf
format (68 bytes). Only filenames cross the Lisp boundary. **The files are
unencrypted.** Anyone with a copy can impersonate the node. Protect backups
with encrypted storage and transfer them over a secure channel. Stop the old
node before running the same identity elsewhere.

Use a trusted local filesystem and trusted ancestor directories. The immediate
parent directory must belong to the effective user and forbid group and other
writes. Use mode `0600` for an existing key and ensure no ACL grants additional
access. The shim requires a regular file owned by the effective user with a
single link. It rejects symlinks at the key and its immediate parent.

For each new key or copy, the shim writes and syncs a private temporary file
in the destination directory, renames it without replacement, then syncs the
directory. Concurrent first starts use the winning key. After a crash, treat
any leftover `.identity-*` files as sensitive. After a sync error, verify the
file and peer ID before retrying because the rename may already have succeeded.
