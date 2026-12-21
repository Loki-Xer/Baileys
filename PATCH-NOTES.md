# Message-secret encryption patch (WhiskeySockets PR #2978) for Baileys 7.1.0 lib

Decryption of edits, encrypted reactions, poll votes, event responses/edits, community comments
and Meta AI (msmsg) replies is now done inside the library.

## New files
- lib/Utils/message-secret-crypto.js  (HKDF + AES-GCM, node:crypto only)
- lib/Utils/message-addon.js          (decrypt core)

## Changed files
- lib/Utils/index.js            exports the two new modules
- lib/Utils/process-message.js  processMessageAddon(); addon target keys normalised; old encEventResponse block replaced;
                                encReactionMessage not counted as a real chat message
- lib/Socket/chats.js           passes upsertType to processMessage
- lib/Socket/messages-recv.js   old decryptSecretEncryptedMessage block removed; handleBotMessage() for <enc type="msmsg">

## Your bot must
1. getMessage(key) must return the ORIGINAL message incl. messageContextInfo.messageSecret
   (store messages you send AND receive). If missing, nothing is decrypted (debug log only).
2. Remove any manual poll / edit / reaction decrypt code.
3. Listen to events:
   - messages.update: update.message.editedMessage.message (edits, key.id = original id),
                      update.pollUpdates (votes), update.eventResponses
   - messages.reaction: encrypted reactions
   - messages.upsert: comments (commentMetadata.commentParentKey), Meta AI replies

Old exports decryptSecretEncryptedMessage / rewriteSecretEditToProtocolMessage are left in process-message.js but no longer used.

# Ports from upstream Baileys 7.2.1
Core, reconnect and crash handling are unchanged.
- WA Web version 2.3000.1058448691
- lib/Utils/interactive-messages.js (new): sendMessage keys `interactive`, `replyButtons`, `list`, `template`,
  `nativeFlowResponse`; helper getInteractiveResponse(msg); <biz> node added in relayMessage
- Media download rejects a directPath without a leading "/"
No .d.ts typings added for the new keys.

Example:
    await sock.sendMessage(jid, { interactive: { body: 'Menu', nativeFlow: { buttons: [
        { type: 'quick_reply', text: 'Ping', id: 'ping' } ] } } })
    const reply = getInteractiveResponse(msg)   // reply?.id === 'ping'

## 7.2.1 fixes ported
- Catalogs/collections use MEX queries; retry resends encrypted once; video seconds/width/height from MP4;
  animated sticker detection; quoted replies in 1:1; polls V5/V6; name-less creds.update no longer sends presence;
  communities metadata/list; phoneNumber in groupParticipantsUpdate; newsletterCreate without picture
- music-metadata removed (new lib/Utils/audio-duration.js)
- Sound stickers: kept your existing handling
- Not added: baileys-voip calls, group history sharing

# 7.2.2 ports (hand-applied)
- Sound stickers: sendMessage(jid, { sticker, sound }) - Ogg Opus or M4A, max 1 MB / 30 s
- Albums sent as media type "collection"; own-device encryption failure no longer blocks a send
- Retry limit no longer resets; phone-code pairing resume and custom browser names; macOS Desktop
- Android buttons/lists (hosted business <biz> node); ranged download fixes
- Calls: getStatus, issuePrivacyTokens, setCallStanzaHandler, readTcToken, issueTcTokenIfNeeded
Not ported: business agent assignment, status handshake fallback, retry reason codes,
sender_drop stub, placeholder resend key cleanup

## Calls (in your bot)
npm i baileys-voip@0.1.2 node-datachannel    (FFmpeg needed to play audio)
    import { createCallManager, createAudioPlayer, createAudioResource, entersState, CallStatus } from 'baileys-voip'
    const calls = createCallManager(sock)           // once per socket
    const call = await calls.place('91XXXXXXXXXX@s.whatsapp.net')
    await entersState(call, CallStatus.Active, 45_000)
    const player = createAudioPlayer()
    call.subscribe(player)
    player.play(createAudioResource('./hello.mp3'))


# Sticker pack sending (ported from upstream)
sock.sendMessage(jid, { stickerPack: { name, publisher, cover, stickers: [{ data, emojis }] } })
Max 60 stickers, 1 MB each. Non-WebP input needs sharp. Also adds the missing sticker-pack media keys used by pack download.
