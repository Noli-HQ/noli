# Share a thread with a friend

Friends is an experimental feature. Hosting requires a build of Noli Mesh with Friends support.
Choose **Settings → Friends** and select the machine where the thread lives.
Turn on sharing, choose a display name and check the public name carefully. The public
name stays in certificate records. Follow the Tailscale prompts, then wait for an address.
Keep the machine online while your friend is reading.

Open the thread menu and choose **Share with a friend**. Select an existing friend or
**Someone new**. Send the copied link privately. The link contains your display name and
the thread title. The first person to use it within seven days can become your friend.
Check the join notice. Remove the friend immediately if someone unexpected joins.

Your friend can read the entire conversation, including earlier turns, files, tool results
and live output. These may include sensitive data. Stopping the share cannot take back
anything already seen or downloaded.

## Join and suggest

Open the link in Noli or paste it under **Settings → Friends → Open an invite**.
Check the address and the machine you are joining from, enter your display name and choose
**Join**. The connection belongs to that machine. You do not need your own Tailscale account.
Look for shared threads in the sidebar.

Use **Suggest** to propose a message with up to four files totaling 10 MB. The owner
can inspect the files, then choose **Send** or **Dismiss**. Only Send puts the message
and its attachments into the agent conversation. Up to three suggestions can wait at once.

## End access

- **Stop sharing** or **Leave** ends one share. The owner can invite that friend again.
- Turning sharing off disconnects everyone. Turning it back on restores existing shares.
- **Remove** on the host ends all shares for that friend. On the receiving machine it
  forgets the connection. Ask the host for a fresh invitation to reconnect.
- If the invite was lost before anyone joined, the host can copy a new one in Friends.
  The previous link stops working.

After restoring a backup, review **Settings → Friends** before enabling access. The backup
may include people you removed later and may omit newer connections. If the public address
changes, remove the old connections and send new invitations.
