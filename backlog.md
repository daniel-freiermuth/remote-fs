# Backlog

All open work, in one place. `requirements.md` says what we need and why, `design.md` says how it works, and this file says what is still to do.

## How it works

- **Inbox:** anyone adds anything here, in any form. One vague line is enough.
- **Now:** what is being worked on, at most two items.
- **Next:** in order, the most important first. Each item says why it matters and when it is done.
- **Later:** grouped by milestone, roughly in order. One or two lines each.
- **Ideas:** may never happen. They need a decision or a reason first.

Rules:

1. **Items get more concrete as they move up.** Details for far-off items would be outdated before they are used.
2. **Things found along the way are added at once**, not fixed in passing, unless they block the current item. Possible data loss goes to the top of Next.
3. **Finished items are deleted** in the commit that finishes them, and that commit names the number. Git keeps the history. Lasting knowledge goes into `design.md`.
4. **Review after each milestone, or when Next has fewer than three items:** empty the inbox, check whether each item is still true, merge duplicates, delete what no longer matters, sort again.
5. **Numbers stay the same** when items move, and are never reused. Next free number: 94.

Order of importance: possible data loss, security, what the current milestone needs, everything else.

## Inbox

Empty.

## Now

Nothing in progress.

## Next

### 35. Mutation testing for all older code

- **Why:** pull requests only look at changed lines. In `core/src/server.rs` it once found 42 changes that no test noticed. On 2026-12-28, 35 of about 100 were not noticed in `storage` and `server`, though without the tests of the client. The recent part of the client is done (177 of its 828).
- **Done when:** every small mistake in `core`, `storage` and `server` is noticed, or has a true reason in `.cargo/mutants.toml`. The client comes afterwards. It takes hours, so use the workflow Mutants on GitHub.

### 56. Check stored content regularly

- **Why:** a disk can damage files silently. The server only notices when somebody reads them, perhaps after the last good backup is gone.
- **Done when:** the server reads all its content again and again, slowly enough that nobody waits for it, and the admin can see what is damaged. Restoring it belongs to 42.

### 83. Priorities between devices

- **Why:** each client only orders its own transfers. If one downloads something large, others still wait behind it on the server's 1 MB/s.
- **Done when:** it is measured how long one device waits while another downloads or uploads something large. If it is clearly longer than beside a transfer of its own, the server answers small requests first.

## Later

### Milestone 2: pending changes

- **19. Instant moving and copying inside the folder.** Moving already is, except between shared folders later. Copies could reuse the content instead of reading and storing it again.
- **76. Deleted files are still uploaded** if their upload has begun while they were open. Nothing is wrong afterwards, but for a large file it wastes time and space.
- **78. Fast `fsync` without instant copies.** On ext4, the first write after an `fsync` still copies the whole file (see `design.md`, section 3.3). With 1 GB, that takes about as long as writing it.
- **21. Config file and proper command line**, e.g. with `clap`.
- **67. Date of the top folder.** It is always 1970.

### Milestone 3: users, sharing

- **23. Users and permissions.** Currently every device sees and may change everything. Knowing a checksum must neither reveal that some content exists nor give access to it, also not through `Offer`, `Create` and `SetContent`.
- **24. Share folders** with chosen users, without an admin.
- **66. Trash.** Deleting in GNOME Files moves files into a folder `.Trash-1000` at the top, which is uploaded like any other. Others must not see it, and moving something there out of a shared folder must delete it for everyone.
- **25. List and restore old versions, only for the admin.** Needed before 26: what can't be listed can't be checked before it is deleted. Daniel has decided that users don't need access to old versions for now.
- **26. Clean up unused content on the server.** Dangerous, see `design.md`, section 6. Until then, nothing is deleted. Needs number 25 first: what can't be listed can't be checked before it is deleted.
- **27. Storage limits per user.** Also for unfinished uploads: a client can fill the server's disk today.
- **28. Readable folder tree** for recovery without our software.
- **29. Alerts on mass changes.**

### Milestone 4: web access

- **30. Web interface** that works on phones.
- **31. Public links** with password and expiry date.
- **32. Thumbnails** made by the server.

### Milestone 5: trial

- **46. Versions of the programs themselves.** Protocol and databases have their own numbers. Still open: numbers for client and server, the layout of the content folders, and what may be combined with what.
- **44. Old database copies** are kept after every upgrade and never removed. Remove them once the new version has worked for a while.
- **53. Limits for slow and very many connections**, so one client can't use up all of the server's. Also check the token before reading up to 32 MB of a request.
- **33. Installation, updates and monitoring** of client and server as services.
- **34. Separate backup**, including a tested restore.

### Any time

- **58. A full disk on the server** makes it forget which parts of all unfinished uploads it has, so they start again. Nothing is lost.
- **59. Old answers are never removed.** The server keeps its answer to every change, to recognize repeated ones. Clients could say which they no longer need.
- **61. Btrfs makes mistakes after a power cut**, both rarely. In about 1 of 300 test runs with many cuts each, it could not be mounted (`failed to recover log trees`, `Object already exists`). In others, it gave the name of one file to another. The client notices wrong names in its cache and fetches those files again. On GitHub, `SYSTEM=btrfs SEED=74 just power` showed the first one (Ubuntu 26.04). Find out whether these are known bugs, report them with a small example otherwise, and decide which file system to recommend for laptops.
- **74. Report to Ubuntu** that the AppArmor profile of `fusermount3` in 26.04 lacks `mount options=(rw, rprivate) -> /`, unless somebody has. Without it, no FUSE folder disappears after a crash. Our client removes its own when it starts.
- **62. Two power cuts in a row**, the second one while client or server still recover from the first. `just power` always lets them finish.
- **36. Profiling and multithreading.** Measure first where time is spent, e.g. for 18.
- **69. Limit connections per device.** Each client keeps one open to wait for news. A compromised device could open thousands, and nothing stops it yet. Limits per address would need the header `X-Forwarded-For`, believed only from the reverse proxy.
- **42. Damaged content on the server** is noticed when it is read, but only written to the log. It should be reported, and restored from the backup or a client that has it.
- **43. Reading on a full disk.** If pending changes fill the disk, uploaded files larger than about 4 MB can't be opened until there is space. They could be read without storing them.
- **37. Review how we use SQLite** against current recommendations: settings, indexes, queries.
- **49. Use waiting times during the first list.** At 1 MB/s it takes 165 s, of which only 128 s are the transfer. The client could ask for the next block while it stores the last one.
- **73. A restored server that lacks very much.** What it lacks is compared in memory and written in one transaction. With hundreds of thousands of such files, the client may need several GB and stand still for a while. Measure first.
- **71. Deleted files stay in the lists forever,** on client and server. Reading a folder also reads everything that was ever deleted in it. Measure first; the client may only need deleted folders.
- **38. A folder with 250,000 entries takes 0.65 s to list.** Probably rare.

### Polishing

- **8. "Always keep here"** for folders: downloaded ahead, also what is added later, and never removed from the cache. The status tells whether they are complete or don't fit on the disk.
- **11. Opening a photo folder must not download it.** GNOME Files reads every picture completely to make thumbnails: 100 MB for 60 photos; for movies a part, 14 MB for one of a minute. It downloads nothing if thumbnails are already in `~/.cache/thumbnails`. Our own thumbnail program can be registered in `~/.local/share/thumbnailers` and is then used instead of the normal one. The thumbnails should come from the server (32), made by a separate program without network and without access to other files.

## Ideas

- **65. Shorten failing runs automatically**, as `proptest` does: leave out steps as long as the failure stays. Our simulator only prints the whole run. Its steps depend on each other through one random number, so they would first have to become a list.
- **40. OAuth** or another external login. Is it worth it for five users?
- **45. Server also accepts the previous protocol**, so clients can be updated a bit later. Until they are, they can't open files that aren't cached. Worth it before the trial or with a phone app, not while the protocol still changes often.
- **47. WebDAV or SFTP** as an additional access for phones and other programs. Not a replacement for our protocol: neither has pending changes, change lists or conflict checks. WebDAV could spare us a phone app.
- **92. HTTP/3** instead of several connections with HTTP/1.1. It runs in the program instead of the system, so uploads could use BBR without root, and a connection can survive a change of network. By itself it doesn't help against lost packets: all streams share one speed limit, and with Cubic every loss lowers it. Costs: a younger library, and HTTP/1.1 is still needed where UDP is blocked. Uploads are already close to the full speed, so it needs another reason, e.g. a phone app. Measure through Caddy first, as for HTTP/2 (`design.md`, section 5).
- **48. Other storage than a local disk**, e.g. S3. The core already reaches storage only through an interface; the server's content files don't yet. Needs a reason first.
- **80. A folder for Windows or macOS.** `core` and most of the client don't depend on Linux; the folder itself does (FUSE), and so do instant copies and noticing new networks. First find out what each system offers for files that are downloaded when opened.
- **41. Per-folder cache rules**, e.g. "remove movies after one day".

## Questions for Daniel

Open decisions are in `design.md`, section 11, and `requirements.md`, section 8. The next one needed is how long to keep old versions, before 26.