# Design

Status: milestone 0 is reached (section 8). How to build, run and test it is in [README.md](README.md). Requirement IDs refer to [requirements.md](requirements.md); the choice of foundation is explained in [comparison.md](comparison.md).

The focus is on pending changes, because that is where data is most easily lost.

## 1. Overview

```mermaid
flowchart LR
  programs[Programs] --> folder[Linux folder]
  folder --> client[Client]
  client --> local[(Local state)]
  client <-->|local or internet| server[Server]
  browser[Browser, phone] --> server
  server --> files[(Files on ZFS)]
  files --> backup[(Backup machine)]
```

| Part | Job |
|---|---|
| **Linux folder** | Shows all files and passes every operation to the client (FUSE) |
| **Client** | Works entirely on local state and exchanges changes in the background |
| **Server** | Checks permissions, orders changes, stores files, serves web access and links |
| **ZFS** | Snapshots and corruption checks |
| **Backup machine** | Fetches data from the server, which has no access to it |

### Foundation

Client and server are written from scratch **in Rust** and share one code base. [dotfs](https://github.com/progrium/dotfs) is written in Go, so we use it as a reference, not as a base.

| Idea taken from dotfs | Different in our design |
|---|---|
| Complete file list, then a stream of changes | Saving is local first instead of waiting for the upload |
| Checked, resumable uploads | Parts of files can be read |
| Replacing a file only if its version matches | Files have stable IDs, not only paths |
| Readable files on the server | Content is stored separately from names, plus a readable folder tree |
| Separate areas per user | Shared folders, devices and old versions |

A mixed solution, with dotfs as the server and a Rust client, would save some work at first. But file IDs, sharing, old versions and partial reads all change the server too, so we would maintain two languages and a heavily modified copy.

### Structure

| Part | Contents |
|---|---|
| `core` | All decisions about pending changes, conflicts and recovery, and the messages shared by client and server. **No direct access to disk, network or clock** |
| `storage` | SQLite and content files on a real disk, for client and server |
| `client` | Linux folder, transfers, status |
| `server` | Connections, permissions, sharing, web access |
| `simulator` | Runs `core` with a simulated disk, network and users (section 7) |

Keeping `core` separate is the most important structural decision. It lets us test very many crash and network sequences quickly and repeat every failure exactly.

Rust prevents many memory and concurrency errors at compile time. **It does not prevent wrong decisions about data**, such as deleting a file too early. The rules in section 2 and the simulator are there for that.

### Libraries

| Job | Library | Reason |
|---|---|---|
| Linux folder | `fuser` | Most widely used option in Rust |
| Network | `tokio`, `axum`, `reqwest`, `rustls` | Established; ordinary HTTPS also serves browsers |
| Database | `rusqlite` (SQLite) | Proven crash safety, with direct control over when data is written to disk |
| Checksums | `blake3` | Fast, and suited to checking files in parts |
| Messages, database rows | `postcard` | Compact, and defined by the Rust types themselves |

Instant copies need no library: Rust's normal file copy uses reflinks where the file system supports them.

**`fuser` needs caution.** Its authors state that a coding agent has written most of it since version 0.18, with at least a brief human review. Versions 0.21 to 0.23 appeared within three days, with breaking changes in the latest two. We therefore use a fixed version, update deliberately, rerun all tests each time and keep its use in one small module so it can be replaced.

## 2. Rules that must always hold

Code and tests are checked against these rules.

1. **A local copy that isn't confirmed is never deleted automatically.** Only the user can discard it.
2. **Only a user's delete operation deletes.** A missing file, empty cache or failed disk never does.
3. **Every change names the version it is based on.** If the server has another version, nothing is overwritten.
4. **The server confirms only what it has checked and durably stored.**
5. **Others see the old version or the complete new one**, never something in between.
6. **Repeating a request is harmless.** The same change is never applied twice.
7. **Only the server software changes stored files.** Snapshots, backups and recovery read them.

## 3. Pending changes

### 3.1 What is stored locally

- **File list:** all files the user may see, in a database (SQLite). It is never loaded into memory completely.
- **Cache:** downloaded content, which can be deleted at any time.
- **Pending area:** changed content, separate from the cache. Cleaning the cache cannot touch it.
- **Change records:** one per changed file or folder, in the same database.

A change record contains:

| Field | Purpose |
|---|---|
| File ID | Stays the same when a file is renamed or moved |
| Base version | The server version the change started from; empty for new files |
| Current name and folder | Where the file should be |
| Content, size, checksum | What should be uploaded |
| Change ID | Lets the server recognize repeated requests |
| State, time, last error | For the status display |

**We store the desired result, not a list of every step.** Saving a file 50 times while offline leads to one upload. A new file deleted before its upload leaves nothing to do.

### 3.2 States

```mermaid
stateDiagram-v2
  [*] --> Editing: file changed
  Editing --> Pending: closed
  Pending --> Uploading
  Uploading --> Pending: connection lost
  Uploading --> Editing: changed again
  Uploading --> Safe: confirmed
  Uploading --> Conflict: other version on server
  Conflict --> Safe: both versions stored
  Uploading --> Attention: refused
  Attention --> Pending: retry
  Safe --> [*]
```

### 3.3 Saving

1. Opening a file for writing creates a separate working copy. The cached original stays unchanged.
2. The program reads and writes the working copy. Only a program that writes can finish a new version by closing it, never one that only reads the file at that moment, such as a search indexer.
3. On close, the client records the change and returns immediately, without waiting for the network. If other programs go on writing to the same open file, it isn't finished yet, see below.
4. The content is safely on disk **before** its record counts as pending and before anything is sent. Until then the previous content is kept, and a restart checks the checksum and returns to it if the newer content is damaged.

**When is it safe against a power cut?**

| Program does | Guarantee |
|---|---|
| Requests durable storage (`fsync`) | Content and record are on the local disk when the call returns |
| Only closes the file | On disk within about one second, similar to a normal local disk |

"Durable" here means on the client. The status still shows the file as pending until the server confirms it.

**Several programs can share an open file**, as in `(first; second) > file`: started programs inherit it, and each one closes it. If the first one finished the file, a crash would leave half of it in place of the old version. The kernel doesn't say whether someone else still has the file, so the client looks in `/proc`: does the program that closes it, the one that opened it, the last one that wrote or a parent still have it open for writing? If the closing program wasn't the last to write, all programs it has started count, too. Shells move open files to another number and back for a moment, so "no" only counts if two looks in a row are the same. Then the last of them saves it. This costs less than 0.1 ms per saved file.

The kernel also reports the end of an open file a little after the program has closed it. By then, the next program may have emptied the file, so whether someone else writes is checked again right before saving.

Two cases can't be told apart from a finished file, and count as one: a program writes something, starts another one that goes on writing, and closes the file first; and programs that `/proc` doesn't show to the client.

**Nobody waits for the disk without asking for it.** Syncing takes long, so it runs in the background, in steps:

1. Sync all new content.
2. Note in the database which content is synced, and which changes will be sent.
3. Sync the database, once for everything.
4. Only now, send the changes and delete content that is no longer needed.

Programs can go on between all steps. What they save meanwhile belongs to the next round, and doesn't count as durable yet. While many files are saved, the client pauses between the rounds, so the disk has time for the programs, and many files share one sync. The simulator lets anything happen between the steps, including power cuts.

**When the disk refuses a write**, nothing can be taken for granted any more. Linux reports the failure only once; the next `fsync` succeeds without writing anything. On ext4, even writing the same data to the same place again doesn't help: after a power cut the file contains zeros. Therefore:

- **What could not be synced is written again to a new file**, never to the same place. This applies to content and to both databases. Downloaded parts are freed and fetched again.
- **It gets the old place only after it is synced.** Other pending files may have the same content, and the old copy may be fine after all.
- **SQLite doesn't empty its journal on its own.** It ignores errors when it does, so we do it ourselves.
- **After a start, only what the database calls synced is trusted.** Another process may have seen the failure before.
- **Damaged content never becomes a new version.** Before a program's changes are added to a file whose last version isn't synced yet, that version is checked. A file that was written over a longer time is synced before its checksum is calculated.

**Not even names are certain.** After a power cut, Btrfs sometimes gives the name of one file to another. Our files never have two names, so the client recognizes this and fetches the file again. It also never writes into a file that is already there, which could be a different one.

**Saving a large file again takes only as long as the change.** Databases sync after every transaction, so nothing may read the whole file:

- **Checksums of the parts are remembered** while the file is open. Only parts of 256 KB that were written since are read again. The checksum of the file is then joined from all of them, see "Checksums and partial transfers".
- **The next write goes to a new instant copy**, because the saved version must not change any more. Before that, the disk is asked whether it has everything. The client has had this very file open since it was empty, so it hears of every failure. Only after one, the whole file is read and compared.
- **Replaced versions that were never sent are deleted.** They would only push useful files out of the cache.

Measured with 4 KB changes and `fsync` on Btrfs (`syncing_a_large_open_file`): 5 ms at 1 MB and 8 ms at 1 GB. Reading everything took 2.1 s at 1 GB. Without instant copies, the whole file is still copied each time.

**Many programs save through a temporary file** and then rename it over the original. The client recognizes this as a new version of the original, so its history and conflict checks keep working.

**Files that stay open for a long time**, such as logs and databases, would only be uploaded when they are closed. If the local file system supports instant copies (reflinks, e.g. Btrfs or XFS), a version is uploaded 10 minutes after the first change (`--upload-open-after`), and again 10 minutes after the next one:

- **It is from one moment:** nobody can write while the copy is made. The file is synced before, so this takes only an instant. A program that recovers from a power cut can also recover from such a version.
- **Larger files wait longer:** another 10 minutes for every 100 MB. The server keeps every version, and 5 GB every 10 minutes would be 700 GB per day.
- **What is on its way arrives.** The change is sent first, and the server then asks for the content. If the program saves again meanwhile, that waits for the next time. Otherwise a database that syncs every second would start over forever.
- **If someone else changes the file**, nothing more is uploaded until it is closed. That makes one conflict copy instead of one every 10 minutes.
- **After a crash**, the last such version is in place, and the working copy with everything after it is in `recovered/`.
- **Without instant copies**, the file waits until it is closed.

The status always lists open files as "open, not uploaded", and says up to when the server has everything.

**Very many changes go in portions.** The client keeps a queue of everything pending: first what was sent before, then moves, deletions and new folders, then content from small to large, and deleted folders last. One round looks at the first 10,000 changes.

- Changes may depend on each other: a new file needs its folder, and a name must be free. Whatever has to wait for something outside of the portion is held back.
- If everything in it has to wait, the portion grows until something can go.
- If too many could go then, it is halved. One half always has changes that wait for no others. Only changes that all wait for each other stay together, such as two files that swap names.
- The answers are handled in steps of about 20 ms, so that programs don't have to wait.

### 3.4 Working with files during an upload

The upload must not contain a mix of two versions:

- **With reflinks:** the upload uses an instant copy, and editing continues separately.
- **Without them:** a file is only uploaded after it is closed, and every program that writes gets a new working copy.

In both cases the server checks the complete content before accepting it. A mix would fail that check.

Creating, renaming, moving and deleting take effect locally at once, even without a connection.

### 3.5 Uploading and confirming

```mermaid
sequenceDiagram
  participant C as Client
  participant S as Server
  C->>C: Calculate checksums
  C->>S: Offer: changes, base versions, checksums
  S-->>C: Parts needed
  C->>S: Send parts (resumable)
  C->>S: Commit: change IDs
  S->>S: Check permission, version, full content
  S->>S: Write content to disk
  S->>S: Record all accepted changes in one transaction
  S-->>C: Result for each change
  C->>C: Move content to cache, remove records
```

- **One request can contain many changes**, so small files don't need a round trip each. Very small files are sent directly with the offer.
- **Changes that depend on each other are sent together**, and the server treats one request as a unit. This is needed for swapping two names, or for `mkdir new; mv old/* new; rmdir old; mv new old`. Whole folder trees can also be uploaded without waiting for each level.
- **A change that was sent stays unchanged until the server answers**, even if the user continues editing. It may have been applied although the answer was lost. Later edits follow as a separate change.
- **A change that was sent only waits for others that were sent before**, never for newer ones. Otherwise changes could wait for each other forever.
- **A file is not uploaded while a program has it open for writing.** Others would see it half-finished.
- **Each change gets its own result.** One conflict doesn't block the others.
- **If the connection breaks during upload**, it continues with the missing parts.
- **If only the confirmation is lost**, the client repeats the commit. The server recognizes the change IDs and returns the same answer.
- **If the server crashes**, a change is either recorded completely or not at all. Content without a record is harmless and is cleaned up later.
- **Order:** folders before their contents, then small files before large ones. Large files still get a share of the bandwidth, so they always progress.

### 3.6 Conflicts

| Situation | Result |
|---|---|
| Two people edit a file | The server version keeps its name; the other is saved beside it as `Report (conflict, Anna's laptop, 2026-12-24).odt` |
| One edits, one deletes | The edited file stays |
| Both make the same change | No conflict |
| Both create a folder with the same name | The folders are merged |
| Two people move the same file | The first move wins; no content is affected |
| One renames, one edits | Both apply; name and content have separate versions |
| Two moves would put folders inside each other | The later move is not applied |
| A folder is deleted while someone adds a file to it | The folder stays |

The conflict copy is uploaded like any other file, and both users can see it.

### 3.7 Refused changes

A change can be refused because access was revoked, storage is full or a name isn't allowed. The client then:

- keeps the content and stops retrying permanent errors,
- shows the file under **"Needs attention"** with the reason,
- offers "retry", "save elsewhere" and, after confirmation, "discard".

If a shared folder is no longer accessible, its pending files move to the local folder `Unsynced changes`. Removing an account never deletes them.

### 3.8 After a crash

The client checks its records when it starts:

- **Pending changes** continue uploading automatically.
- **Files that were open during the crash** may be incomplete. If an older version exists, it stays unchanged and the recovered content is saved beside it as `(recovered)`. New files keep their name.
- **Content without a record** is moved to `recovered/` and shown in the status. It may be damaged, so it must not stand in for an intact file with the same content.
- **If the database is damaged**, the client doesn't upload or delete anything automatically. It keeps the pending area and reports the problem.

**The folder itself** normally disappears with the client, because `fusermount3` watches it. Where that fails, for example on Ubuntu 26.04, only errors come from it until the client starts again and removes it first.

**When the client is asked to end**, for example at logout, the folder disappears at once, even if someone uses it. Programs that are still writing get up to 5 seconds. After that, everything is made durable; unfinished files are treated as after a crash.

### 3.9 If the server was restored from a backup

The server then lacks its newest changes, although it has confirmed them, and clients may have the only copy. **Clients notice this and bring back what they still have, without being asked.**

**Noticing it.** Comparing the number of the last change is not enough: other clients soon get a restored server past it. Each start of the server therefore gets a random ID, and clients remember the last change they heard of together with the start that made it. If the server doesn't know both, it is older, and answers with the list of all its starts. A client that lacks nothing goes on normally.

Numbers also cover a client whose data folder was deleted or restored: its numbers would start again, and the server would mistake new changes for old ones. Such a client needs a new device token, and keeps its data folder.

**Bringing it back:**

1. The client compares the starts of the server with those it knows. This shows the **last shared change**. Up to it, both have the same history; the server uses all later numbers a second time, for other changes.
2. It receives the whole list of the restored server and keeps it beside its own. Until then, it sends nothing, deletes nothing from the cache, and programs still see the old list.
3. It takes the content that the server lacks out of the cache.
4. A single transaction replaces the old list and turns the differences into pending changes. A crash before it repeats these steps, a crash after it changes nothing.

| Since the backup | Result |
|---|---|
| A file or folder was created, changed, moved or renamed | It is so again |
| Something was deleted | It is deleted again, unless someone has changed it since the restore |
| Someone saves the same file on the restored server first | Both versions stay, the newer one keeps its name |
| Several devices have the same version | It is brought back once |
| Someone else's version was never opened here | Only a device that has it can bring it back |

**What neither the server nor this device has** is named in the status. This isn't necessarily lost: as soon as another device brings it back, the message disappears. Otherwise it may be in another backup, or gone. Deleting `recovered/missing files.txt` dismisses the message.

**Rules that are easy to get wrong**, all found by the simulator:

- **A change that is taken back must leave its content**, as long as a newer version isn't safely on the disk. Otherwise a power cut takes both.
- **Numbers of the lost history mean nothing on the restored server.** A new file starts without any, and what was brought back carries a mark instead: it may only replace what existed before the backup.
- **Folders can be inside each other** when moves on several devices meet. The server lets one stay where it was. If it has lost both, the client has to decide the same, or they wait for each other forever.
- **IDs can be given out twice**, too. The server picks those of conflict copies itself, and gives the number of a device that it doesn't remember to a new one. Something made after the backup is only the same if name or content also match.
- **Nobody may replace what was brought back without having seen it**, not even a program that has had the file open all along. Both versions stay.
- **The server counts every decision as a change**, also that two folders are one. Otherwise a restore that forgets only this couldn't be noticed.

**Limits:**

- A device that was never connected before the backup can't know which changes are shared. It brings everything back, but something deleted since then may reappear.
- The restored server doesn't know devices that were added after the backup. They have to be added again and keep their data folder; then they bring back their files as well.
- Without any device that has the newest files, they are lost. Clients keep everything they have saved or opened only until the cache is full.

**If a device is added again** with its data folder, for example because it was removed by mistake, it goes the same way, although the server lacks nothing. The device has another number now, and the server neither accepts new files with the old one nor says what became of changes that were on their way. The list shows it: a new file that is in it has arrived, any other gets a new ID. A changed version may have become a conflict copy; it is recognized by its content and by the old number in its name, and isn't sent a second time. Without pending changes of this kind, nothing special happens.

### 3.10 Status

One line answers the most important question: **can I put the laptop away?**

| Status | Meaning |
|---|---|
| All safe | The server has confirmed everything |
| 3 pending, 2.1 GB, about 35 min, oldest 12 min | Still uploading |
| Offline, 3 pending | Waiting for a connection |
| 1 needs attention | The user must decide |
| The server was restored from a backup; finding out what it lacks | See section 3.9. Then "pending" until everything is back |
| 2 not on the restored server and not on this device | Another device may still bring them back |
| Not certain that the server still has everything | This device was reset or restored |
| Not running | Nothing is being uploaded |

**The running client answers this itself**, through a socket in its data folder. A stored answer could be outdated, and after a crash it would stay that way. If nobody answers, the status is "Not running", never "All safe". Files that are open or could not be saved count as not safe.

It is available as a command, later also as a desktop icon, with details for each file. A notification appears if nothing has been uploaded for 24 hours although changes are pending.

## 4. Reading and cache

- **Listing:** from the local file list. The server sends changes as they happen.
- **Reading:** in parts of 256 KiB, with up to 8 parts read ahead while a program doesn't skip, fewer over a slow connection (section 5). Each part is checked on arrival. At 1 MB/s a part takes about 0.3 s; with 1 MiB it would take over a second.
- **Opening** a file needs its first part, so a missing connection shows at once. Later parts can still fail with a read error, but never show wrong data.
- **Partly downloaded files survive a restart.** Which parts are there is noted only after they are safely on disk, so a power cut can't leave a damaged part that counts as good.
- **Changed while reading:** an open file continues with the version it started with.
- **Editing a large file that isn't cached:** version 1 downloads it completely first. At 1 MB/s that is slow, but it is simple and rare in our use.
- **Cache policy:** maximum size (`--cache-size`, 100 GB) and minimum free space (`--keep-free`, 5 GB). The files unused for longest are removed first. "Always keep here" and rules per folder can follow later.
- **Only confirmed content can be removed.** Pending changes are in another folder that the cleaning never looks at. They don't count towards the maximum size.
- **A movie larger than the cache** can be played: parts that were already watched are dropped while it plays. The client first notes durably that a part is gone and only then frees its space, so it can never show zeros as content.
- **Exceptions:** files that are open completely, or open for writing, stay until they are closed, even above the limit.
- **Disk full:** the cache is emptied first. If that isn't enough, saving fails with the normal "disk full" error. Programs can't use the last 8 MB: the database needs them to confirm uploads, which is what frees space again.
- **Thumbnails:** the server creates them and the client provides them to the file browser. Otherwise GNOME Files downloads every picture of a folder completely, just to show it: 100 MB for 60 photos. Its setting "only local files" doesn't help, because it takes our folder for local.
- **Search tools:** the one of GNOME (LocalSearch) doesn't look into the folder, even after a restart. Others are asked to skip it.

### What Linux may remember

Asking the client separately about every file made `ls -l` slow. Listing a folder therefore sends names and details together, and Linux may answer for one second on its own. This must never show anything wrong for long, or damage what programs read:

- **Changes from other devices** make Linux ask again for everything.
- **Opening a file** makes it ask for the size again. With an old size, programs would read a new, longer file only up to its old end. A test makes sure of this.
- **Details are left out** if anything has changed since the listing was made.

| | Before | Now |
|---|---|---|
| `ls -l`, 10,000 files | 823 ms | 56 ms |
| `find -size`, 400 folders with 10,000 files | 1,090 ms | 118 ms |

`cargo test --release -p holdall-client --test folder listing -- --ignored --nocapture --exact` measures it again.

### Millions of files

A test with 3 million generated files in 250,000 folders gave these rough values:

| Measured | Result |
|---|---|
| Local database including checksums and index | 353 MB |
| Reading a folder with 10,000 entries | 21 ms |
| Reading a typical folder | Under 1 ms |
| Compressed list without checksums | 72 MB |
| Additional checksums | 96 MB, cannot be compressed |

For the first connection this means:

1. **Folders the user opens come first**, so work can start immediately. To find one name, the client asks for just this name instead of loading the whole folder around it. After 16 names it loads the folder along the way.
2. The remaining list follows in the background, in blocks that can be resumed.
3. **Blocks are sorted by column and compressed with zstd:** first all IDs, then all names, and so on, each as the difference to the one before. With real file names this needs 37 bytes per file instead of 81, of which 32 are the checksum. **Checksums are therefore sent along.** Leaving them out would save about a minute once, but every file without one would need special treatment in the conflict rules.
4. Afterwards the client only asks for changes since its last known number.

**A folder that isn't loaded yet is never shown as empty.** The client loads it first or, without a connection, reports an error. Otherwise programs could mistake missing knowledge for missing files. The same applies to a single name: until the folder is loaded or the server was asked for it, the client doesn't claim that a name is free.

**Lists are never kept in memory completely**, neither on the client nor on the server. Only pending changes are, with about 500 bytes each. If the database can't be read, the process ends: treating the failure as "no such file" could lose data, while a crash is safe.

The server doesn't need a separate change log. Every file and folder, including deleted ones, stores the number of its last change, so the client receives everything with a higher number. This works after any time offline, and a file changed 50 times is sent once.

## 5. Network

- **A reverse proxy (Caddy) encrypts the connection** and takes care of the certificates. The server itself only listens on its own machine, without encryption. It needs no headers from the proxy yet; once it needs the address of a client, it may only believe them from the proxy.
- **The client only sends its token over HTTPS, or to its own machine.** It accepts the certificates the system accepts and never follows redirects.
- **There is one address, at home and elsewhere.** At home the router sends the requests straight back, so nothing has to be switched, and login and permissions are the same.
- **A new network is noticed at once.** Linux tells about every change of addresses and routes. Many don't matter, e.g. those of containers, so the client then asks which of its own addresses leads to the server. If it is another one, or there was none in between, the client gives up everything under way and starts again on new connections. A movie goes on after about 0.1 s, and changes from others arrive as fast. Not noticed is another network with the same address and no gap in between; then the time limits below help.
- **Reading waits for a lost connection**, for up to 30 seconds since the loss. So a tunnel or a restart of the server only pauses a movie. Afterwards it fails at once: opening a folder with 100 photos while offline must not take 100 times as long. The same applies if the client has started without a connection.
- **Priority:** what a program waits for, then lists and small changes, then large uploads and what is read ahead. Lower ones use what is left, see below. Later, public links come last.

### Protocol

Our own messages, sent over HTTP/1.1 as `POST`. HTTP only transports them; it needs no special proxies or firewalls. The messages are Rust types from `core/src/protocol.rs`, encoded with postcard, a compact binary format.

| Address | Purpose |
|---|---|
| `/exchange` | Everything about lists and changes. Many requests at once, answers compressed with zstd |
| `/read` | One part of a file (256 KiB) with the hashes that prove it. Separate, so that reading doesn't wait for lists |
| `/versions` | The contents that a file has or once had, so that only changed parts are downloaded (section 6) |
| `/wait` | Answered as soon as the last change has another number than the client says, at the latest after a minute |

**A connected client always has one `/wait` open.** When it is answered, the client fetches the changes with an exchange. So changes from other devices appear at once, and an idle client sends only two tiny requests per minute: the next `/wait`, and one exchange in case news ever got lost. The answer only says that there is news. If waiting fails, the client asks every second instead.

**HTTP/1.1 is enough.** Measured through Caddy with 1 MB/s and 50 ms delay, two runs each:

| | HTTP/1.1 | HTTP/2 |
|---|---|---|
| Download of 15 MB | 16.4 s | 16.4 s |
| The same with 1% of the packets lost | 19 s | 38 to 45 s |
| Opening a small file meanwhile, median | 0.4 s | 1.1 s |

HTTP/2 sends everything over one connection, where a lost packet stops all requests, and a request has to wait behind the others. HTTP/3 solves the first and may be worth it for phones.

Connections can also break without a sign, e.g. if the router restarts. If one breaks, the client replaces all of them. One in use is replaced if nothing sent arrives for 6 seconds. An unused one is tested after 10 seconds and replaced a few seconds later. The status can say "Connected" that long although the server is gone; "All safe" stays true.

**Large transfers don't hold up the rest.** Whatever is sent at once waits in the slowest router on the way, and everything after it waits behind. So the client keeps that queue short. While parts of files are on their way in any direction, it sends a tiny request every 0.1 s and measures how long the answer takes, compared with the fastest one: above 0.3 s fewer parts go at once, below 0.15 s more, from 1 to 24. Below one part, it is divided (see below). The transfers themselves don't tell, because nobody knows how much of a part has arrived, and a lost packet delays it as well.

- **Reading:** a part that a program waits for is asked for at once, also if it was already queued to be read ahead. The others, and files downloaded completely to change them, have to fit into the short queue. One always goes on. The kernel asks for up to 1 MB at once: the first part goes at once, the others and what comes next are queued right away.
- **Uploading:** parts of files are sent beside lists and changes, each on its own connection. It starts with one part, and sends more only after one has arrived: at 10 KB/s the queue isn't long yet when the first measurement comes back.

At 1 MB/s and 50 ms, in seconds (typical, longest). `waiting_for_a_busy_line` in `client/tests/folder.rs` measures it:

| Meanwhile | Opening a small file | A change arrives | A change leaves |
|---|---|---|---|
| Nothing | 0.1 | 0.1 | 0.04 |
| A movie is read, before | 1.0, 2.3 | 0.8, 1.4 | 0.04 |
| A movie is read, now | 0.35, 0.7 | 0.4, 0.7 | 0.04 |
| A large upload, in rounds | 0.5, 0.6 | 0.4, 0.7 | 0.7, 0.7 |
| A large upload, beside | 0.4, 0.6 | 0.2, 0.6 | 0.3, 0.8 |

The transfers themselves are at most 4% slower. This only works within one device: several of them share the server's connection equally.

**Over slow connections, parts travel in pieces.** At 10 KB/s, one part of 256 KB takes 25 s, and everything else waited behind it. Now a part can be asked for, or sent, in pieces of 16 KB or more, one after the other.

- **The same measurement decides:** if the queue is still above 1 s with a single part under way, the pieces get smaller. If it is below 0.5 s and the last piece took less than 1 s, they get larger again, up to whole parts. Only then are more parts sent at once. Every network starts with 16 KB, so at home a few more requests are needed once.
- **The smallest pieces take turns.** Otherwise each large transfer would have one in front of a small file. The beginning of a part never waits for its turn, because it may be all of a small file.
- **A part still counts only as a whole.** The client checks it with the proof when all pieces are there. The server notes how much of a part has arrived (`Staged::begun`). If a piece gets lost, it ignores the following ones, and the client sends the part again.
- **The first measurement may already be in the queue.** So no more than 1 s counts as the normal time of a connection.
- **Smaller pieces don't help.** With 8 KB, waiting was about the same, and transfers took up to 11% longer.

Longest time of four openings at 10 KB/s and 50 ms, in seconds, and of several runs (`LINE=80kbit`, `waiting_for_a_busy_line`):

| Meanwhile | Opening 10 KB, before | now | A change arrives, before | now | A change leaves, before | now |
|---|---|---|---|---|---|---|
| Nothing | 1.2 | 1.3 | 0.2 | 0.2 | 0.1 | 0.1 |
| A movie is read | 10 | 2.9 | 39 | 3.6 | 0.2 | 0.1 |
| A large file is opened to change it | 10 | 2.9 | 38 | 3.6 | 0.1 | 0.1 |
| A large upload | 17 | 1.6 | 11 | 0.9 | 4.9 | 1.8 |

Transfers themselves, download and upload in KB/s:

| Connection | Before | Now |
|---|---|---|
| 10 KB/s, 2 MB | 224 s, 224 s | 233 s, 235 s |
| 50 KB/s | 47, 47 | 46, 44 |
| 200 KB/s | 190, 183 | 189, 179 |
| 1 MB/s with 5% lost packets, three and two runs | 619–758, 676–775 | 698–771, 608–808 |

At 1 MB/s and 100 MB/s without lost packets, nothing has changed.

**Lost packets hardly slow transfers down.** TCP takes every loss for a jam, and the connection gets slower. Several connections together go on. `LOSS=2` in front of `speed_of_a_large_file` measures it, here in KB/s at 1 MB/s and 50 ms:

| Lost packets | Upload, one connection | Upload, now | Now, with BBR | Download, before | Download, now | Now, with BBR |
|---|---|---|---|---|---|---|
| None | 855 | 870 | | 920 | 920 | |
| 0.5% | 410 | 910 | | 830 | 910 | |
| 2% | 180 | 890 | 910 | 615 | 850 | 900 |
| 5% | | 700 | 890 | | 605 | 870 |

- **BBR** is another way for the system to react to losses. A single connection with it already reached 785 KB/s at 2%, but only root can switch it on, for the whole machine. So the client doesn't rely on it. On the server it helps downloads over very bad connections; see the README. It was measured with the same test in a virtual machine like the one of `just power`, because it needs a kernel module.
- **Several connections alone changed nothing for uploads.** At first, content was still sent in rounds, and changes waited for the end of each. So that they don't wait long, a round was only one to three parts, too few for several connections.
- **Downloads had several connections, but rarely used them.** The kernel asks for 1 MB at once, and the client fetched these four parts one after the other, and read ahead only afterwards. Neither a better measurement of the queue nor reading further ahead helped until that was changed.
- **Without the trailing question:** the server tells which parts are missing, and the client asks again only after it has sent all of them. That saves a round trip for every few parts. Lost parts show in the last answer.
- **Messages can overtake each other now.** Only `Feed` and `Commit` are sent strictly one after the other. So only for these the server checks that the client isn't older than its own answers (section 3.9). Otherwise a delayed part would look like a client restored from a backup, and the device would be refused.

**A gigabit connection is used almost completely.** `LINE=800mbit DELAY=25 speed_of_a_large_file` measures it, `SIZE=1600` with 1.6 GB instead of 400 MB. In MB/s, of the 95 that fit through besides the headers of the packets, on a machine with other work:

| There and back | File | Download, before | Download, now | Upload, before | Upload, now |
|---|---|---|---|---|---|
| 1 ms | 400 MB | 91 | 94 | 80 | 81 |
| 50 ms | 400 MB | 34 | 71 | 32 | 66 |
| 50 ms | 1.6 GB | | 88 | | 79 |

- **What counts is how much is under way.** With 50 ms, 100 MB/s are 5 MB or 20 parts; 8 were allowed. With 32 it isn't faster than with 24.
- **Reading ahead has to go further than that.** Programs read in order, so a single late part stops them, and by then the others have arrived and the connection is idle. It now goes up to four times as far as the connection takes at once: 2 MB on slow ones, 24 MB on this one.
- **The first second is slower,** because TCP starts slowly. An upload also contains calculating the checksum on both sides.
- **Slow and bad connections** are as before, because the short queue still decides; with 5% of the packets lost, downloads even got about 11% faster and uploads 24%.
- **Larger parts don't help at 1 Gbit/s.** Only uploads at 10 Gbit/s may gain. Measured with `PART`, both `part_size` and `MAX_REQUEST` changed, 24 parts under way, averages of three runs on a machine with other work, in MB/s, down / up. 4 MB parts with only 6 under way weren't faster than with 24, except for uploads with 50 ms (68). The results for 10 Gbit/s vary by up to a third, one upload even by half.

  | Part | 1 Gbit/s, 50 ms (800 MB) | 1 Gbit/s, 1 ms (800 MB) | 10 Gbit/s, 1 ms (1.6 GB) |
  |---|---|---|---|
  | 256 KB | 79 / 71 | 95 / 82 | 306 / 162 |
  | 1 MB | 75 / 72 | 95 / 80 | 339 / 215 |
  | 4 MB | 64 / 66 | 94 / 81 | 297 / 220 |
- **Measuring had two mistakes of its own.** The simulated connection dropped packets because it only had space for 1000, and the test's proxy held back the end of every part for another round trip. Older numbers for 100 MB/s, such as 17 MB/s, were too low because of that. The server itself holds nothing back.

**Very bad connections still get everything done:**

- **Little is lost when a connection breaks.** One message has at most one part of a file (256 KiB), or small files of that size together. Before, a connection that always broke after 600 KB never got a large file through. After a failure, one part is sent at a time, and the next attempt waits 0.1 s, then longer and longer, up to 5 s.
- **Only silence is given up,** after a minute. As long as something arrives, an answer may take as long as it needs. While sending, nobody tells how much has arrived, so a request gets one more second per 1000 bytes.
- **A slow connection isn't called a lost one.** If one request makes a queue in front of the router, others can fail although the connection works. The status says "Connected, but very slowly" then.

With 2% of the packets lost and an interruption every few seconds, the test above took 63 s instead of 104 s. At 3 KB/s, everything arrives at nearly the full speed.

Every request carries the protocol number and the device's token. An exchange also names both databases and the last change the client has heard of, so that a reset or restored side is noticed (section 3.9).

| Request in an exchange | Answer |
|---|---|
| `Feed`: what has changed since number 4812? | Changed files and folders, up to 10,000 at once |
| `Folder`: what is in this folder? | Its files and folders. Only until the first list is complete |
| `Name`: what is called this in this folder? | The file or folder, or nothing. Also only until then |
| `Offer`: I have this content | Which parts are missing |
| `Part`: here is one of them | None; the next offer shows what arrived |
| `Compare`: this file is similar to the one you have; here are the hashes of its parts | None; the next offer shows what is still missing |
| `Commit`: do these changes | A result for each: done, merged, conflict, refused, or content missing |

**Example:** Anna saves `Report.odt` while Ben has the folder open.

1. Anna's client sends `Offer` with the checksum. The server answers `Missing` with the parts it needs. If the file is larger than one part, they first find out which ones have changed, see "Checksums and partial transfers".
2. The client sends the `Part`s and another `Offer`. Now nothing is missing.
3. The client sends `Commit`: change 17, new content for this file, based on version 4812. The server checks the content, stores everything durably and answers `Done` with version 4813.
4. If this answer is lost, the client sends change 17 again. The server knows the number and repeats its answer.
5. Ben's client has been waiting for news. The server answers, the client asks for changes since 4812 and receives the new entry. The content is read through `/read` when Ben opens the file.

If Ben had saved first, the file would no longer be at 4812. The server would then keep both versions and answer `Conflict`.

## 6. Server

### Storage

Names and content are stored separately:

```mermaid
flowchart LR
  space[Space] --> node[File or folder]
  node --> history[History]
  node --> content[Content]
  history --> content
```

| Element | Contents |
|---|---|
| **Space** | Owner, members, permissions, storage use, last change number |
| **File or folder** | Permanent ID, parent, name, current version, number of its last change, whether it is deleted |
| **History** | Every state that a file or folder ever had, with the device that made it and the time |
| **Content** | Unchangeable file, identified by its BLAKE3 checksum |

- **Everything except the content is in SQLite.** Each content is one normal file on ZFS, whatever its size.
- **The database transaction is the only moment a change becomes valid.** The content must be safely on disk before it.
- Renaming or moving a folder within a space changes one database row, however many files it contains.
- Identical content is stored once. Because content never changes, editing one copy cannot affect another.
- **The server says "I already have this" only for content the user can access.** Otherwise people could find out which files others own.
- Content is requested through a file that has or had it, not through its checksum. Knowing a checksum gives no access.

We don't split files into small shared chunks for storage. It would save little space for media, and one cleanup mistake could damage many files.

### Readable folder tree

The server maintains a second, read-only tree with the real names (SAFE-11). Its entries are links to the same content, so it needs little extra space.

- It is only for recovery without our software. The server never reads it.
- It may lag slightly behind and can be rebuilt completely from the database.
- Only the administrator can access it, because it contains everyone's files.
- Files must not be edited there, since that would damage the stored content. They are write-protected, and regular checks would reveal a change.

### Checksums and partial transfers

BLAKE3 calculates a file's checksum as a tree. One checksum therefore covers several needs:

| Need | How the tree helps |
|---|---|
| Checking part of a file | About 1 KB of extra data proves that a part belongs to a 10 GB file |
| Resuming | Parts already received are known to be correct |
| Sending only changed parts | Comparing two trees shows which parts differ |

The trees take about 0.7 GB for 3 TB. They only save time: the server checks every part before sending it, and calculates a missing or damaged tree again.

**Uploads only contain changed parts.** A file that the server has another version of is compared before anything is sent:

1. The client sends `Offer` as always. The answer also says up to which part the server has compared already.
2. The client sends the hashes of the next parts with `Compare`, at most 1000 at once (256 MB). That is 32 bytes for 256 KB, so 128 KB for a file of 1 GB. They are read while programs go on, and other changes go ahead in between.
3. The server compares them with its current version of this file, whichever that is, and copies the equal parts into the upload, as if they had been sent.
4. The client sends the parts that are still missing. The server checks the complete content as always, so nothing depends on the comparison being right.

- **The client needs no old version and remembers nothing.** This also works after a restart, and if a program has written the whole file again. A connection that keeps breaking doesn't start over, because the server says how far it got.
- **A damaged old version can't stop a new one.** If the complete content turns out wrong although parts were copied, the server doesn't compare again, and the client sends everything.
- **Hashes tell nothing about other files.** The server only compares with the file that is being changed.
- **If data was inserted near the beginning**, everything after it is sent again. Solving that would add complexity with little benefit for media and office files. New files are sent completely too, even if they are similar to others.

Measured with 4 KB changed in the middle, over 1 MB/s and 50 ms (`changing_a_large_file`):

| File | Sent | Uploaded after |
|---|---|---|
| 10 MB | 0.3 MB | 0.7 s |
| 100 MB | 0.3 MB | 0.9 s |
| 1 GB | 0.4 MB | 3 s |

About 1 s of the 3 s is the client reading the file when it is closed. Sending all of it takes 17 minutes.

**Downloads only contain changed parts, too.** If an older version of a file is in the cache, the client takes from it what has stayed the same:

1. It asks for the last 1000 contents of the file with `/versions`, and looks which of them it has. Up to 4 of them are used, the newest first, because the last ones may only be here in part. Nothing about this is stored.
2. For every part it needs, it sends the hashes of its old bytes at the same place with `/read`.
3. If one of them is right, the server answers with the proof only, otherwise also with the 256 KB.
4. The client checks its old bytes with the proof, just like received ones. So a damaged old version, a hole in one that is only partly here, or a wrong answer never does harm. At worst the part is fetched.

- **Opening takes no extra round trip.** The versions are asked for together with the first part, which is therefore always fetched. Files with a single part don't ask.
- **If the old version was removed from the cache**, everything is fetched as before. It isn't kept longer for this.
- **If the versions can't be fetched,** everything is fetched until the file is opened anew some time later.

Measured by the same test, reading everything on another device that had the version before, over 1 MB/s and 50 ms:

| File | Received | Read after | Before |
|---|---|---|---|
| 10 MB | 0.6 MB | 0.9 s | 10 s |
| 100 MB | 0.9 MB | 1.5 s | 1.7 min |
| 1 GB | 4.4 MB | 9.5 s | 17 min |

"Before" is calculated from the size. About 1 KB goes back and forth for each unchanged part. Normal downloads are as fast as without this, also over a gigabit connection.

### Checking uploads while others go on

Checking a complete upload means reading all of it, and copying equal parts takes long without shared blocks. Everything else the server does holds one lock, so that would hold up everyone. Therefore the core only begins such work (`Server::begin`) and hears of its result (`Server::finish`). In between, nobody waits for the lock.

- **Nothing becomes valid before it is checked and on the disk.** A change that needs the content is answered with `NeedContent` until then, and an `Offer` with nothing missing. The client therefore sends the change again and not the content.
- **The device that uploads doesn't have to wait either.** Its exchange is answered after 0.5 s at the latest, so its other changes go on and no timeout is needed for very large files.
- **Small files are checked first and together**, up to 64 MB at once. They don't wait for a large one.
- **An upload belongs to its check alone.** Its file has a name of its own, and parts that arrive meanwhile are ignored. After a failure the server forgets all uploads, and new ones use new files. So work that still goes on can't change anything that was checked.
- **Content is synced before it gets its final name.** Two devices may send the same at the same time, and the second must not replace what is safe by what isn't.
- **A failed sync concerns everyone.** For many files, the whole file system is synced, and that reports a failure only once. `Contents::failures` counts them, so other uploads from before a failure don't count as safe.

Measured with 2 GB on an NVMe disk with Btrfs (`others_during_a_large_check`), typical and longest:

| While it is checked | Before | Now |
|---|---|---|
| Another device asks for changes | 1.0 s, 1.0 s | 0.2 ms, 6 ms |
| Another device saves a small file | 1.6 s, 1.6 s | 4 ms, 0.2 s |

The check itself takes about as long as before, 1.2 s. Hard disks aren't measured yet.

### Saving while others go on

A change must be on the disk before anyone hears of it, and on a hard disk that takes 40 ms or more. So the lock is only held while a change is stored, not while the database is synced (`App::sync`).

- **One sync covers everyone who waits.** Whoever comes while it runs waits for the next one together.
- **An answer waits only if it tells something that isn't durable yet** (`Answer::after`). Results of changes always do. Listing a folder does if it was just changed. Opening a file never does, because clients only know durable versions.
- **"Everything up to here" means what is durable.** Clients that wait for news hear of a change after its sync, and a client that knows everything durable gets "nothing new" at once.
- **A new device hears everything, though.** It may have been added again and sent changes under its old number. If it didn't hear of them, it would send them a second time.
- **After a failure**, the server reads its state again and syncs all of it before it goes on.

Measured with five devices that save all the time, beside an upload of 50 MB, on a simulated hard disk (100 MB/s, 20 ms per flush) with ext4 (`others_save_on_a_slow_disk`):

| | Before: 5% above | longest | Now: 5% above | longest |
|---|---|---|---|---|
| Opening a file | 82 ms | 839 ms | 0.6 ms | 2 ms |
| Listing a folder | 81 ms | 248 ms | 0.7 ms | 2 ms |
| Changes of others | 83 ms | 649 ms | 101 ms | 184 ms |
| Saving, typically | 0.38 s | | 0.25 s | |

Btrfs is similar. The simulated disk didn't charge for jumping from place to place then.

**Opening a file never waits for storing changes.** The file system can hold up a write for 0.7 s while it syncs, and whoever stores a change has the lock. So opening uses a connection of its own, which only reads (`Db::reader`). After a failure, when the database is replaced, it gets the new one, too.

**The journal of the database is emptied beside everything else** (`Db::commit`). Once it has 32 MB, after about 700 changes, its pages go to places all over the database, and on a hard disk that takes a second or more.

- **A thread does it over another connection,** again and again until less than 100 new pages were added meanwhile. Only the rest is moved with the lock.
- **It syncs the database itself.** SQLite only does that if nobody wrote anything meanwhile, and would leave all the waiting to the last step.
- **A failure there counts like any other:** the database is replaced by a copy. Until then, the journal is never emptied again. Linux reports a failed write only once, so a second try would succeed without writing, and the journal with the only safe copy would be gone. A test found this; before, a power cut at that moment could have lost confirmed changes.
- **If the thread doesn't keep up,** everyone waits for it at 128 MB.
- **A file of ours keeps other processes out** (`x.db.lock`). SQLite's exclusive mode would also refuse our own second connection.

Measured with 100,000 folders and five devices that save all the time for a minute, on a simulated hard disk as above, with 1 ms for each jump (`storing_changes_on_a_slow_disk`). The longest time, and how many of about 12,000 took more than 0.2 s:

| | ext4, before | ext4, now | Btrfs, before | Btrfs, now |
|---|---|---|---|---|
| Opening a file | 1.4 s, 4 | 0.14 s, 0 | 1.6 s, 4 | 0.26 s, 2 |
| Listing a folder | 1.4 s, 4 | 0.35 s, 4 | 1.6 s, 4 | 1.0 s, 9 |
| Saving, of about 2600 | 1.5 s, 20 | 2.0 s, 67 | 1.8 s, 20 | 1.2 s, 103 |

"Now" is the worst of three runs. Saving has to wait for the disk anyway. It now competes with the thread for it, instead of standing still completely: more saves take a bit longer, and fewer take over a second. Asking the server for a folder still needs the lock, and waits 0.2 s for the last step; clients list folders from their own list.

**Old and new versions share the equal parts on the server's disk** if the file system supports it. Seen with `filefrag` on Btrfs. ZFS calls it block cloning, which still needs testing; without it only the disk use is higher.

### Cleaning up

Deleting unused content is the most dangerous job on the server. Therefore:

1. A version expires only after the retention time, and never while it is the current one.
2. Content that no version uses is marked first and deleted only after another 14 days.
3. Immediately before deletion, the server checks again that nothing uses it.
4. If the database was restored or reports an error, cleaning up stops until an administrator allows it.

### Software versions

- **Protocol:** every request and every answer carries one number. If it differs, the server doesn't read the request and the client doesn't believe the answer. Both say which side needs an update. Pending changes wait on the client and are sent once the versions fit again.
- **No support for several protocols at once.** With five users, updating everyone is simpler than testing every combination.
- **Stored data** has its own number, separately for client and server. Older data is upgraded at the start, in one transaction, after a copy was saved as `client.db.format-2`. A database from a newer version is refused before anything is written.
- **Samples of every stored format are kept as tests**, because pending changes and answers are stored in the form of the Rust types, where even a new order of fields changes their meaning. Another test notices changes to the messages.

### Old versions and backup

Three layers cover different problems:

| Layer | Protects against | Who can delete it |
|---|---|---|
| Old versions kept by the server | Mistakes, conflicts, encrypted files | The server, after the retention time |
| ZFS snapshots | Bugs in our server software | The system administrator |
| Separate backup machine | Loss or takeover of the whole server | Only the backup machine |

**The server remembers every change.** Each new file, save, rename, move, changed date and deletion adds a row to the table `history`: the complete state of this file or folder afterwards, the device that caused it, and when the server received it.

- **Every earlier moment can be rebuilt completely**, with all places and names, e.g. the one before an attack. For each file, the last row up to that moment counts. The simulator does this for several moments of every run and compares the result with what was there.
- **The number of the change gives the order, not the time.** The server's clock may be set back. For changes made offline, the time is when they arrived; when a file was last changed on the device is in its own date.
- **The device may have caused something indirectly**, e.g. a conflict copy, or a deleted folder that comes back because someone else saves a file in it.
- **Nothing ever replaces or deletes a row.** That will be part of the cleanup (number 26).
- **The device is a number.** Its name is in the file `devices`, and numbers are never given to another one. Whoever removes a device there should note its name.
- **Before format 4 of the database**, only the contents were kept. Upgraded ones have these without name, device and time, and the state at the upgrade without the last two.

Each row takes about 90 bytes. Nobody can look at the history yet without reading the database by hand (number 25).

The server software runs without the rights to delete snapshots. The database must be backed up in a consistent state together with the files, which a common ZFS snapshot provides.

### Sharing

- **A space** is the unit for permissions: each user has a private one, and each shared folder becomes its own.
- Sharing a folder turns it into a space with members who may read or edit. It stays where it is for the owner and appears under `Shared with me` for others.
- The server checks membership for every request and only sends file lists the user may see.
- Moving files between spaces is technically a copy followed by a delete. The delete happens only after the copy is confirmed.
- **Single files** can be shared later as a space containing one file.

### Security

- Each device has its own key, which can be revoked.
- Disabling a user also stops their devices and links.
- Each user has a storage limit, checked before the upload starts. Old versions count towards it and are shown separately. They are never deleted early to make room, because an attacker could use that to destroy the history.
- Mass changes, logins, sharing and deletions are logged; unusual amounts trigger an alert.
- Public links are random, expire by default and can have a password.

### Web access

A simple web interface is part of the same server, so one login and one permission check cover everything. copyparty would need separate accounts, and revoking a user could leave links active (SEC-4).

## 7. Testing

Tests are written together with the code. They use generated data only.

1. **Random operations:** many random operations run on our folder and a normal local folder. Both must end up identical.
2. **Interruptions at every step:** client and server are stopped at each step of saving and uploading, then restarted.
3. **Power cuts and failing disks:** simulated ones in every test run, and real ones in a virtual machine. There, client and server work on real file systems (ext4 and Btrfs) whose disk loses any selection of unflushed blocks or refuses writes. Only data confirmed as durable may be assumed to exist, and no cached file may be damaged.
4. **Bad connections:** 50 ms latency, 1 MB/s, lost packets, dropped connections, seconds of silence. The kernel itself loses and delays the packets (`netem`), so TCP behaves as on the road. The real programs run at both ends.
5. **Several clients:** simultaneous edits, moves and deletes. Every version ever saved must still exist somewhere.
6. **Cleaning up:** runs constantly during the other tests. No content still in use may ever disappear.
7. **Size:** 3 million files, including the first connection, a folder with 10,000 files and renaming a very large folder.
8. **Reading during writing:** other programs open files while they are being written. This caught rclone.

**Checksums are calculated from what the test program wrote**, not from the client's copy. Otherwise an error in the local copy would go unnoticed.

The failure tests in section 6 of the requirements are the final check.

### The simulator

**The problem:** the worst mistakes need several unlucky events in a row, such as a power cut just after a save, while an answer is lost and someone else renames the folder. With real computers we would hardly ever see that, and could not repeat it.

**The idea:** `core` makes all decisions, but reaches disk and network only through interfaces. The simulator puts simple replacements behind them, all in memory and in one program. A thousand runs with three laptops and a server take a few seconds.

```mermaid
flowchart LR
  dice[Random numbers] --> users[Users]
  dice --> network
  dice --> disks
  users --> client[Client from core]
  client <--> network[Network: a list of messages]
  network <--> server[Server from core]
  client --> disks[Disks in memory]
  server --> disks
  users --> notes[Notes: what was saved]
  notes --> check{Compare}
  server --> check
```

| Replaced | How it behaves |
|---|---|
| **Users** | Save, move, delete and create folders. There are only five names, so they often get in each other's way |
| **Network** | A list of messages on their way. Any of them may arrive next; 15% get lost, 10% arrive twice, 3% of the file parts are damaged |
| **Disk** | Remembers what was synced. A power cut keeps that. From everything else, the newest database changes disappear, and content may be intact, cut off, full of zeros or gone |
| **Failures** | A laptop or the server is killed or loses power, also in the middle of an operation: the disk stops working after a random number of steps |

A third of the runs each let a laptop send at most 1, 3 or 1,000 changes at once, so changes often have to wait for others.

**One run:**

1. Up to 600 random steps. Each one is something a user does, messages being exchanged, or a failure.
2. Then everything works again, and all changes must arrive within a limited time.
3. Finally, the simulator checks the result.

**What is checked:**

- After every restart: pending content is intact, and nothing damaged is trusted.
- Before anything is sent: it is durable on the laptop.
- When a folder is opened: it is complete, or the client says that it must ask first.
- At the end: every saved version still exists, unless a user replaced or deleted it. All laptops and the server agree. The history tells exactly what was on the server at several earlier moments. No file is in a deleted folder, and nobody finds content that no user wrote.
- With a single laptop and no power cuts, the result must be exactly what the user did.

The simulator keeps its own notes for this, made from what the users wrote and not from what the client says.

**Everything random comes from one number, the seed.** The same seed always gives the same run, as long as neither the code nor the test's settings change. So every failure can be repeated as often as needed.

#### Example: one missing line

Before a change counts as pending, its content must be durable on the disk (section 3.3). In `Client::flush`, one line does that:

```rust
self.disk.sync_contents(&unsynced)?;
```

Without it, everything seems to work: 1,000 runs without power cuts find nothing. With power cuts, 757 of 1,000 fail. The shortest failure we found takes seven steps. This is its log, with seed 11690:

```text
   1  laptop 1: makes everything durable, sends 1 messages
   2  arrives   laptop 1 to server: what changed after 0?
   2  arrives   server to laptop 1: changes 0 to 0: nothing
   4  laptop 1: save /a #98aa48
   5  laptop 1: makes everything durable
   7  laptop 1: power cut, starts again

pending content #98aa48 is damaged after a restart
```

Read it like this:

- **Steps 1 and 2:** the laptop asks for the list of files. There are none yet.
- **Step 4:** the user saves `a`. `#98aa48` is the beginning of the checksum of its content.
- **Step 5:** the client believes that everything is durable now. The database is synced, the content is not.
- **Step 7:** after the power cut, the database still says that `a` waits for its upload, but the content is damaged. The server has not received it yet, so it is lost.

In steps 3 and 6, the dice chose something that had no effect. **With the line in place**, the same run goes on: the laptop uploads the content, and the server confirms `version 1 of a`.

This is also how we check the tests themselves: a mistake planted on purpose must be found. `just planted` does that with every patch in `planted`, including this one.

#### Working with it

```sh
cargo test -p holdall-simulator                      # 1,000 runs of each kind
SEEDS=100000 cargo test -p holdall-simulator         # more of them
SEED=42 cargo test -p holdall-simulator --test simulation three -- --nocapture
```

The last command repeats one run of the test whose name contains `three`, and prints every step. A failing test names its seeds, the shortest runs first. `just shortest three` tries 100,000 on all processors to find an even shorter one, which saves the most time. The usual way to a fix: read the log backwards from the failure, find the first step where something is wrong, correct it, and run many seeds again.

Three more simulations work the same way:

- **A server that is restored from a backup** (`restore.rs`), again and again at any moment, with lost messages, crashes, power cuts, open files and caches that lose content. With one device, everything must be exactly as the user left it. With several, nothing may be lost that nobody has replaced. The rarest mistake here showed once in two million runs, so for changes in this area, run many.
- **A hostile client** sends anything it likes. All rules of the server still hold, and an honest client beside it can go on.
- **A hostile server** answers anything it likes, e.g. because somebody has taken it over. It can show wrong lists, but not crash or hang the client, and not make it delete the only copy of what was saved here. Whoever confirms an upload and then loses it can't be helped: after that, the client doesn't keep the content.
- **Partly downloaded files.**

`server.rs`, `client.rs` and the end of `restore.rs` add exact examples for what random runs rarely reach.

**A fuzzer looks for what chance misses** (`just fuzz`, `fuzz/`). It changes bytes and keeps what reaches new code. Our tests only roll dice and don't know which runs were special. There are four targets:

| Target | The bytes are |
|---|---|
| `message_to_server` | A message, which a server with some files then handles |
| `answer_to_client` | An answer, for a client with a new folder and file that are on their way. Includes the compressed lists |
| `hostile_client`, `hostile_server` | The dice for the two simulations above: each byte decides one thing |

Not included: decompressing (zstd's own job, and limited to 256 MB), the small headers of a request, and everything outside of `core`.

What it finds goes to `fuzz/found`, and a normal test repeats it every time. The fuzzer needs nightly Rust, so its crate is outside of our workspace. Our programs don't contain any of it.

**What it can't show:** mistakes outside of `core`, such as in SQLite, the file system or the Linux folder. Real processes and the virtual machine are there for that. It also only finds what it checks and what its users do.

### Quality

**Boring and correct comes before new features.** But not every part needs the same care. What matters is how much damage a mistake can do:

| Level | Parts | A mistake could | Rules |
|---|---|---|---|
| **1: flawless** | `core`, `storage`, `server` | Lose or reveal everyone's files | All rules below. A feature waits until it meets them |
| **2: solid** | `client` with the Linux folder | Lose the pending changes of one device | Decisions belong into `core`; tests with real processes, kills, full disks and bad connections |
| **3: free** | Experimental clients, tools, later the web interface | Damage what this one account may change | Normal checks only. May be fast and imperfect |

**The border between the levels is the protocol.** Level 3 is only possible because of these rules:

- **The server trusts no client.** Whatever arrives, all its rules still hold, nobody else is affected and it keeps running. Two tests send it arbitrary nonsense, one directly and one over the network, and a fuzzer looks for more.
- **The client doesn't trust the server with what it can't have back.** An entry that can't exist is refused when it is read: a folder with content, a file without, a name like `..` or `a/b`. The same goes for answers that don't fit the question, files that become folders, and numbers that this device hasn't used yet. Before, a hostile server could make the client delete the only copy of a file, or hang.
- **Clients can only add.** Nothing a client sends removes an old version. Deleting for good is a job of the server alone. Whatever an experimental client messes up can be undone.
- **Every device has its own access**, which can be limited and withdrawn on its own.
- **Parts of a lower level never run inside a higher one.** An experimental client is a separate program and shares only the message types.

Still missing for this: permissions per user or device, storage limits (both milestone 3) and restoring old versions. **Until then, an experimental client can change every file**, though the old content is kept.

**Rules for level 1:**

1. **A test must be able to fail.** For every fixed bug there is a test that failed before. `just mutants <file>` changes the code in many small ways; every change no test notices is explained or gets a test. For pull requests, GitHub demands this for all changed lines.
2. **Random tests before examples.** The simulator checks rules that always hold, through crashes, power cuts and lost messages. Every failure can be repeated by its number.
3. **No unexplained crash.** `unwrap`, indexing and similar are refused by the checks. Where something can't happen, `expect` says why. If a request crashes anyway, the server reads its state from the disk again and goes on.
4. **Stop rather than guess.** Damaged data, unknown versions and unreadable databases are errors, never "empty" or "not found".
5. **No `unsafe` code** of our own, in any level.
6. **Few dependencies**, checked for known security problems with every `just check` and every night.
7. **What is stored and sent has a version** and samples of old ones.

**When to run what:**

| When | What |
|---|---|
| Before every commit | `just check`: format, strict lints, dependencies, all tests. About 2 minutes |
| After changes to `core`, before every milestone | `just simulate`: many more random sequences |
| After changes to the connection, before every milestone | `just road`: lost packets and interruptions. For speed and waiting, `speed_of_a_large_file` and `waiting_for_a_busy_line`, each against a client built before the change: both use the one in `target/release`. `just proxy`: a real Caddy, wrong certificates, broken connections. Needs Caddy |
| After changes to anything that writes to a disk, before every milestone | `just power`: power cuts, failing disks and a slow one in a virtual machine. Needs QEMU |
| After changes to level 1 | `just mutants <file>`, and `just planted <names>` with the known bugs that belong to it |
| Before every milestone | `just planted` with all known bugs. It also shows which test notices each one, so luck doesn't count |
| Every push, on GitHub | `just check` and `just proxy` |
| Every pull request, on GitHub | `just changes` as well: tests reach every changed line, and notice small mistakes in them. There is no percentage to reach: an exception needs a reason, for a line as a comment `// Untested: …` directly before it, for a mistake in `.cargo/mutants.toml` |
| Every night, on GitHub | Millions of random runs with new numbers, 50 minutes of fuzzing for each target, the real programs, bad connections, power cuts, and newly known security problems of dependencies |
| Every Saturday, on GitHub | `just planted` with all known bugs |
| When a test fails sometimes, and after fixing it | `just repeat <times> <filter>`, or the workflow Repeat on 8 machines of GitHub. Its slower disks showed mistakes that never appeared here. `just busy <test>` runs many copies at once: with all processors busy, one mistake appeared in 31 of 48 runs, and in none of 10 without |
| Now and then | `just coverage`: lines no test reaches. The workflow Mutants on GitHub: small mistakes in whole files, also in old lines |

This can't prove that there are no bugs. It makes them rare, and limits what one of them can damage.

## 8. Milestones

Each milestone must pass before the next one starts.

| # | Result | Passed when |
|---|---|---|
| 0 | **Riskiest parts tried out**: `core` with the simulator, a minimal server and a simple test folder using `fuser` | Pending changes survive simulated crashes and lost confirmations; normal programs can save through the folder; a list of 3 million files stays fast, and work can start before it is loaded completely |
| 1 | **Read-only folder** | Instant listing, partial reads, cache policy and network switching work |
| 2 | **Pending changes** | All rules in section 2 survive the tests in section 7, for one user with several devices |
| 3 | **Users, sharing** | Permission and revocation tests pass, and the server still has every old version. A comfortable way to restore them can come later |
| 4 | **Web access, links, thumbnails** | Works on phones; links stop when a user is disabled |
| 5 | **Trial** | Several weeks of daily use with **copies** of real files, without unexplained differences |

**Status: milestone 0 is reached.** The simulator, a minimal server and a usable test folder exist. Normal programs can work in the folder, pending changes survive kills of client and server, and opened folders can be used while the first list is still loading.

**The test version is not ready for real files:** every device sees and may change everything. All known limits and open work are in `backlog.md`.

Measured on one machine without network delay: 10,000 tiny files are copied into the folder in 10 to 12 s and are safe on the server 1 to 2 s later. On Daniel's desktop it takes 7 to 9 s. `copying_small_files` in `client/tests/folder.rs` measures it. A 1.5 GB file takes 2.7 s to copy and 7 s to upload.

A million tiny files in 1,000 folders, copied in without a connection (`a_million_pending_files`):

| Measured | Copying in | Uploading | Deleting | Sending the deletions |
|---|---|---|---|---|
| Time | 15 min | 12 min | 4 min | 4 min |
| Most memory of the client | 510 MB | 542 MB | | 797 MB |
| Longest wait when saving another file | 0.1 s | 0.6 s | | 1.3 s once, otherwise below 0.8 s |

A 10-minute video of 292 MB, over a simulated connection with 1 MB/s and 50 ms delay:

| Measured | Result |
|---|---|
| First picture | 0.9 s, 0.6 MB loaded |
| Skipping to another place | 0.6 to 1.2 s |
| Loading 30 s of video | 17 s |

Without a limit, a 1 GB file is read for the first time in 2 s.

With 3 million files in 250,000 folders, the complete list arrives within about 165 s over a simulated connection with 1 MB/s and 50 ms delay (128 MB). Without a limit:

| Measured | Result |
|---|---|
| First start until the folder can be used | 0.2 s |
| Opening a folder with 10,000 files that isn't loaded yet | 0.1 s (0.9 s at 1 MB/s) |
| Opening a small folder that isn't loaded yet, beside 250,000 others | 0.3 s at 1 MB/s |
| Complete list | 23 s |
| Folder with 10,000 files, once loaded | 17 ms |
| Typical folder, once loaded | under 1 ms |
| Starting again | 21 ms |
| Memory of client and server | 60 MB and 48 MB |
| Database of client and server | 498 MB and 814 MB |

Only after milestone 5 may the system hold the main copy of real data. The separate backup must be working by then.

## 9. Where the Musts are covered

| Requirements | Section |
|---|---|
| SAFE-1, SAFE-2, SAFE-4 | 2, 3.5, 7 |
| SAFE-3 | 3.1, 3.3, 3.8 |
| SAFE-5 | 2, 3.9 |
| SAFE-6 | 3.6 |
| SAFE-7, SAFE-8, SEC-5 | 6 (Old versions and backup) |
| SAFE-12 | 3.7 |
| FS-1, FS-2, FS-3, FS-6 | 1, 4 |
| FS-4, FS-11 | 3.3, 3.4 |
| FS-7 | 3.10 |
| CACHE-1, CACHE-6, CACHE-7 | 3.1, 4 |
| NET-1, NET-3, NET-6, NET-8 | 3.5, 4, 5 |
| SHARE-1, SHARE-2, SHARE-4, SHARE-6, SHARE-7 | 6 (Sharing, Security) |
| SEC-1, SEC-2, SEC-4 | 5, 6 (Security) |
| OPS-1, OPS-2, OPS-4 | 6 (Storage), 8 |

## 10. Known weaknesses

- **It is a lot of work, and all of it is new.** Unlike an existing product, it has not been proven by other users. The tests and the trial have to make up for that.
- **`fuser` changes quickly**, and a bug there could affect everything above it.
- **A lost laptop loses its pending changes.** Software cannot prevent this.
- **Some small edits still send a lot of data.** If data is inserted near the beginning of a large file, almost everything is uploaded again.
- **The file system can fail, too.** In our tests, Btrfs rarely could not be mounted after a power cut (`failed to recover log trees`), without any fault of ours. `btrfs rescue zero-log` is meant for this, but gives up the last seconds before the cut.
- **The database is essential.** Without it, names and versions are lost. Snapshots, the backup and the readable folder tree reduce this risk.
- **Existing programs may behave unexpectedly**, especially databases and virtual machines. They should not run directly from this folder.

## 11. Decisions needed

| # | Question | Suggestion |
|---|---|---|
| 1 | Build client and server in Rust? | Decided: yes |
| 2 | How long should old versions be kept? | 90 days, plus snapshots |
| – | Store content separately from names, with a readable folder tree? | Decided: yes |
| – | Do old versions count towards the storage limit? | Decided: yes |
| 3 | May members share a shared folder with others? | No, only the owner |
| 4 | What happens to an owner's shared folders when the owner is disabled? | Members keep access until an administrator decides |
| 5 | Can sharing single files wait until after version 1? | Yes |
