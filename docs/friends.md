# Share a thread with a friend

Friends is an experimental feature. Hosting requires a build of Noli Mesh with Friends support.
Choose **Settings → Friends** and select the machine your friend will connect to.
This is your gateway. Choose a machine you trust with everything you share.
Turn on sharing, choose a display name and check the public name carefully. The public
name stays in certificate records. Follow the Tailscale prompts, then wait for an address.
Keep the gateway online while your friend is reading.

You can also share a thread from another machine on the same Tailscale network.
Connect your app to both machines with full control and turn on Mesh on both.
Only the gateway needs public sharing enabled. The gateway must be able to reach
the other machine over Mesh. They do not need to be paired with each other.
Check the gateway shown in the Share dialog before continuing.

Open the thread menu and choose **Share with a friend**. Select an existing friend or
**Copy invite link**. Send the copied link privately. The link contains your display name and
the thread title. The first person to use it within seven days can become your friend.
Check the join notice. Remove the friend immediately if someone unexpected joins.

Your friend can read the entire conversation, including earlier turns, files, tool results
and live output. These may include sensitive data. Stopping the share cannot take back
anything already seen or downloaded.

## Join and suggest

Open the link in Noli or paste it under **Settings → Friends → Open an invite**.
Check the address and the machine you are joining from, enter your display name and choose
**Join**. The connection belongs to that machine. You do not need your own Tailscale account.
Look for the people icon and the owner’s name in the inbox. If the thread becomes
unavailable, what you were reading stays on screen until its machine reconnects.

Type or dictate a message in the usual composer. You can attach up to four files totaling
10 MB. Use the send arrow to suggest the message to the owner. They can read it in the
timeline, inspect the files and choose **Send** or **Dismiss**. Only **Send** puts the message
and files into the agent conversation. Up to three suggestions can wait at once.

## End access

- Owners can open the friend’s menu in the thread header and choose **Stop sharing**.
  Guests can choose **Leave**. The owner can invite that friend again.
- Turning sharing off disconnects everyone. Turning it back on restores existing shares.
- In **Settings → Friends** on the gateway, switch off a machine under a friend to
  end its shares with them. Switching it back on allows new shares only.
- **Stop all sharing** ends every share from or through the selected machine.
  People with chat-only access can also stop sharing on that machine.
  Use it on each source if you lose the gateway. Revoking or forgetting a machine
  in Noli ends its shares first. The Mesh command line only changes the pairing.
- **Remove** on the host ends all shares for that friend. On the receiving machine it
  forgets the connection. Ask the host for a fresh invitation to reconnect.
- If the invite was lost before anyone joined, the host can copy a new one in Friends.
  The previous link stops working.

After restoring a backup, review **Settings → Friends** before enabling access. The backup
may include people you removed later and may omit newer connections. If the public address
changes, remove the old connections and send new invitations.
