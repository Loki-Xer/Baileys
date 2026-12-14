import { proto } from "../../WAProto/index.js";
import {
  areJidsSameUser,
  isHostedLidUser,
  isHostedPnUser,
  isJidGroup,
  isJidMetaAI,
  isLidUser,
  isPnUser,
  jidDecode,
  jidEncode,
  jidNormalizedUser
} from "../WABinary/index.js";
import { toNumber } from "./generics.js";
import {
  messageSecretCrypto
} from "./message-secret-crypto.js";
import { normalizeMessageContent } from "./messages.js";
const SECRET_ENC_TYPE = {
  EVENT_EDIT: 1,
  MESSAGE_EDIT: 2,
  MESSAGE_SCHEDULE: 3,
  POLL_EDIT: 4,
  POLL_ADD_OPTION: 5
};
const USE_CASE = {
  pollVote: "Poll Vote",
  encReaction: "Enc Reaction",
  encComment: "Enc Comment",
  eventResponse: "Event Response",
  eventEdit: "Event Edit",
  messageEdit: "Message Edit",
  pollEdit: "Poll Edit",
  pollAddOption: "Poll Add Option"
};
const EDIT_KINDS = /* @__PURE__ */ new Set(["eventEdit", "messageEdit", "pollEdit"]);
const MESSAGE_EDIT_WINDOW_SECONDS = 20 * 60;
const BOT_EDIT_TYPES_TARGET_FIRST = /* @__PURE__ */ new Set(["inner", "last"]);
const getMessageAddonEnvelope = (message) => {
  const content = normalizeMessageContent(message);
  if (!content) {
    return void 0;
  }
  if (content.pollUpdateMessage) {
    const { pollCreationMessageKey, vote } = content.pollUpdateMessage;
    return { kind: "pollVote", targetKey: pollCreationMessageKey, encPayload: vote?.encPayload, encIv: vote?.encIv };
  }
  if (content.encReactionMessage) {
    const { targetMessageKey, encPayload, encIv } = content.encReactionMessage;
    return { kind: "encReaction", targetKey: targetMessageKey, encPayload, encIv };
  }
  if (content.encCommentMessage) {
    const { targetMessageKey, encPayload, encIv } = content.encCommentMessage;
    return { kind: "encComment", targetKey: targetMessageKey, encPayload, encIv };
  }
  if (content.encEventResponseMessage) {
    const { eventCreationMessageKey, encPayload, encIv } = content.encEventResponseMessage;
    return { kind: "eventResponse", targetKey: eventCreationMessageKey, encPayload, encIv };
  }
  if (content.secretEncryptedMessage) {
    const { targetMessageKey, encPayload, encIv, secretEncType } = content.secretEncryptedMessage;
    const kind = {
      [SECRET_ENC_TYPE.EVENT_EDIT]: "eventEdit",
      [SECRET_ENC_TYPE.MESSAGE_EDIT]: "messageEdit",
      [SECRET_ENC_TYPE.POLL_EDIT]: "pollEdit",
      [SECRET_ENC_TYPE.POLL_ADD_OPTION]: "pollAddOption"
    }[Number(secretEncType)];
    return kind ? { kind, targetKey: targetMessageKey, encPayload, encIv } : void 0;
  }
  return void 0;
};
const getMessageAddonKind = (message) => getMessageAddonEnvelope(message)?.kind;
const toMessageSecretBytes = (secret) => {
  if (!secret) return void 0;
  if (secret instanceof Uint8Array) return secret;
  if (typeof secret === "string") return Buffer.from(secret, "base64");
  if (secret.type === "Buffer" && Array.isArray(secret.data)) return Uint8Array.from(secret.data);
  return void 0;
};
const getMessageSecret = (message) => toMessageSecretBytes(
  message?.messageContextInfo?.messageSecret ?? normalizeMessageContent(message)?.messageContextInfo?.messageSecret
);
const makeAddonParentLookup = (getMessage) => async (key) => {
  const message = await getMessage(key);
  return message ? { messageSecret: getMessageSecret(message) } : void 0;
};
const buildAddonJidCandidates = (original, addon) => {
  const ordered = [
    [original.lid, addon.lid],
    [original.pn, addon.pn],
    [original.stored, addon.stored],
    [original.lid, addon.pn],
    [original.pn, addon.lid]
  ];
  for (const o of [original.lid, original.pn, original.stored]) {
    for (const a of [addon.lid, addon.pn, addon.stored]) {
      ordered.push([o, a]);
    }
  }
  const seen = /* @__PURE__ */ new Set();
  const pairs = [];
  for (const [originalSender, addonSender] of ordered) {
    if (!originalSender || !addonSender) continue;
    const id = `${originalSender}\0${addonSender}`;
    if (seen.has(id)) continue;
    seen.add(id);
    pairs.push({ originalSender, addonSender });
  }
  return pairs;
};
const toPlainUserJid = (jid) => {
  const decoded = jidDecode(jid);
  if (!decoded) return "";
  if (isHostedLidUser(jid)) return jidEncode(decoded.user, "lid");
  if (isHostedPnUser(jid)) return jidEncode(decoded.user, "s.whatsapp.net");
  return jidNormalizedUser(jid);
};
class JidFormResolver {
  constructor(deps, knownPairs) {
    this.deps = deps;
    for (const [a, b] of knownPairs) {
      if (!a || !b) continue;
      const plainA = toPlainUserJid(a);
      const plainB = toPlainUserJid(b);
      if (plainA && plainB && plainA !== plainB) {
        this.alternates.set(plainA, plainB);
        this.alternates.set(plainB, plainA);
      }
    }
  }
  deps;
  alternates = /* @__PURE__ */ new Map();
  me() {
    const pn = toPlainUserJid(this.deps.me.id);
    const lid = this.deps.me.lid ? toPlainUserJid(this.deps.me.lid) : void 0;
    return { stored: pn, pn, lid };
  }
  isMe(jid) {
    return areJidsSameUser(jid, this.deps.me.id) || !!this.deps.me.lid && areJidsSameUser(jid, this.deps.me.lid);
  }
  async alternate(plain) {
    const known = this.alternates.get(plain);
    if (known) return known;
    let found;
    try {
      if (isLidUser(plain)) {
        found = await this.deps.lidMapping?.getPNForLID(plain);
      } else if (isPnUser(plain)) {
        found = await this.deps.lidMapping?.getLIDForPN(plain);
      }
    } catch (err) {
      this.deps.logger?.debug({ err, jid: plain }, "addon: LID/PN lookup failed");
    }
    const alt = found ? toPlainUserJid(found) : void 0;
    if (alt) {
      this.alternates.set(plain, alt);
      this.alternates.set(alt, plain);
    }
    return alt;
  }
  async forms(jid) {
    if (this.isMe(jid)) {
      return this.me();
    }
    const stored = jidNormalizedUser(jid);
    const plain = toPlainUserJid(jid);
    if (isLidUser(plain)) {
      return { stored, lid: plain, pn: await this.alternate(plain) };
    }
    if (isPnUser(plain)) {
      return { stored, pn: plain, lid: await this.alternate(plain) };
    }
    return { stored };
  }
}
const isSameUser = (a, b) => !!a.lid && a.lid === b.lid || !!a.pn && a.pn === b.pn || a.stored === b.stored;
const fail = (reason, kind, targetKey, error) => ({ ok: false, reason, kind, targetKey, error });
async function lookupParent(targetKey, deps, resolver) {
  const get = async (key) => {
    try {
      return await deps.getParent(key);
    } catch (err) {
      deps.logger?.warn({ err, key }, "addon: parent lookup failed");
      return void 0;
    }
  };
  const primary = await get(targetKey);
  if (primary?.messageSecret) {
    return primary;
  }
  const field = isJidGroup(targetKey.remoteJid) ? "participant" : "remoteJid";
  const jid = targetKey[field];
  const plain = jid ? toPlainUserJid(jid) : "";
  const alt = plain ? await resolver.alternate(plain) : void 0;
  const secondary = alt ? await get({ ...targetKey, [field]: alt }) : void 0;
  return secondary?.messageSecret ? secondary : primary ?? secondary;
}
function decodeAddonPlaintext(kind, plaintext) {
  switch (kind) {
    case "pollVote":
      return { kind, message: proto.Message.PollVoteMessage.decode(plaintext) };
    case "encReaction":
      return { kind, message: proto.Message.ReactionMessage.decode(plaintext) };
    case "eventResponse":
      return { kind, message: proto.Message.EventResponseMessage.decode(plaintext) };
    default:
      return { kind, message: proto.Message.decode(plaintext) };
  }
}
async function decryptMessageAddon(input, deps) {
  if (input.bot) {
    return decryptBotMessageAddon(input, input.bot, deps);
  }
  const envelope = getMessageAddonEnvelope(input.message);
  if (!envelope) {
    return fail("not-addon");
  }
  const { kind, encPayload, encIv } = envelope;
  const targetKey = envelope.targetKey;
  if (!targetKey?.id || !targetKey.remoteJid) {
    return fail("invalid-envelope", kind);
  }
  if (encIv?.length !== 12 || !encPayload || encPayload.length < 16) {
    return fail("invalid-envelope", kind, targetKey);
  }
  const { key } = input;
  const resolver = new JidFormResolver(deps, [
    [key.participant, key.participantAlt],
    [key.remoteJid, key.remoteJidAlt],
    [deps.me.id, deps.me.lid]
  ]);
  const addonAuthor = key.fromMe ? deps.me.id : key.participant || key.remoteJid;
  const originalAuthor = targetKey.fromMe ? deps.me.id : targetKey.participant || targetKey.remoteJid;
  if (!addonAuthor || !originalAuthor) {
    return fail("invalid-envelope", kind, targetKey);
  }
  const [addonForms, originalForms] = await Promise.all([resolver.forms(addonAuthor), resolver.forms(originalAuthor)]);
  if (EDIT_KINDS.has(kind) && !isSameUser(originalForms, addonForms)) {
    return fail("sender-mismatch", kind, targetKey);
  }
  const parent = await lookupParent(targetKey, deps, resolver);
  if (!parent) {
    return fail("parent-missing", kind, targetKey);
  }
  const secret = toMessageSecretBytes(parent.messageSecret);
  if (!secret?.length) {
    return fail("secret-missing", kind, targetKey);
  }
  if (secret.length !== 32) {
    return fail("secret-bad-length", kind, targetKey);
  }
  const candidates = buildAddonJidCandidates(originalForms, addonForms);
  let decrypted;
  try {
    decrypted = messageSecretCrypto.decryptAddon(encPayload, encIv, secret, targetKey.id, candidates, USE_CASE[kind]);
  } catch (error) {
    return fail("decrypt-failed", kind, targetKey, error);
  }
  const used = candidates[decrypted.index];
  let decoded;
  try {
    decoded = decodeAddonPlaintext(kind, decrypted.plaintext);
  } catch (error) {
    return fail("decode-failed", kind, targetKey, error);
  }
  const invalid = validateDecodedAddon(decoded, targetKey);
  if (invalid) {
    return fail(invalid, kind, targetKey);
  }
  if (kind === "messageEdit" && parent.timestampS && input.messageTimestamp) {
    if (toNumber(input.messageTimestamp) >= parent.timestampS + MESSAGE_EDIT_WINDOW_SECONDS) {
      return fail("outside-edit-window", kind, targetKey);
    }
  }
  if (decoded.kind === "encComment" && !decoded.message.messageContextInfo?.messageSecret) {
    const outerSecret = input.message?.messageContextInfo?.messageSecret ?? normalizeMessageContent(input.message)?.messageContextInfo?.messageSecret;
    if (outerSecret) {
      decoded.message.messageContextInfo = { ...decoded.message.messageContextInfo, messageSecret: outerSecret };
    }
  }
  return {
    ok: true,
    ...decoded,
    targetKey,
    usedJids: { original: used.originalSender, addon: used.addonSender },
    plaintext: decrypted.plaintext
  };
}
function validateDecodedAddon(decoded, targetKey) {
  switch (decoded.kind) {
    case "pollVote":
      return decoded.message.selectedOptions?.every((hash) => hash.length === 32) === false ? "invalid-payload" : void 0;
    case "encReaction":
      return decoded.message.senderTimestampMs === null || decoded.message.senderTimestampMs === void 0 ? "invalid-payload" : void 0;
    case "eventEdit":
    case "messageEdit":
    case "pollEdit": {
      const editedId = decoded.message.protocolMessage?.key?.id;
      return editedId && editedId !== targetKey.id ? "invalid-payload" : void 0;
    }
    default:
      return void 0;
  }
}
async function decryptBotMessageAddon(input, bot, deps) {
  const kind = "botMessage";
  const { key } = input;
  let envelope;
  try {
    envelope = proto.MessageSecretMessage.decode(bot.ciphertext);
  } catch (error) {
    return fail("invalid-envelope", kind, void 0, error);
  }
  const { encIv, encPayload } = envelope;
  const chat = bot.targetChatJid || key.remoteJid;
  if (!bot.targetId || !chat || !encIv || !encPayload || encIv.length !== 12 || encPayload.length < 16) {
    return fail("invalid-envelope", kind);
  }
  const resolver = new JidFormResolver(deps, [[deps.me.id, deps.me.lid]]);
  const targetSender = bot.targetSenderJid;
  const targetKey = {
    remoteJid: jidNormalizedUser(chat),
    id: bot.targetId,
    fromMe: targetSender ? resolver.isMe(targetSender) : true,
    ...isJidGroup(chat) && targetSender ? { participant: jidNormalizedUser(targetSender) } : {}
  };
  const parent = await lookupParent(targetKey, deps, resolver);
  if (!parent) {
    return fail("parent-missing", kind, targetKey);
  }
  const secret = toMessageSecretBytes(parent.messageSecret);
  if (!secret?.length) {
    return fail("secret-missing", kind, targetKey);
  }
  if (secret.length !== 32) {
    return fail("secret-bad-length", kind, targetKey);
  }
  const senderForms = targetSender ? await resolver.forms(targetSender) : resolver.me();
  const preferLid = targetSender ? isLidUser(toPlainUserJid(targetSender)) : isJidMetaAI(bot.author);
  const targetSenders = [
    ...new Set(
      (preferLid ? [senderForms.lid, senderForms.pn] : [senderForms.pn, senderForms.lid]).concat(
        targetSender ? [senderForms.stored] : []
      )
    )
  ].filter((jid) => !!jid);
  const editFirst = !!bot.editTargetId && BOT_EDIT_TYPES_TARGET_FIRST.has(bot.editType ?? "");
  const msgIds = [
    ...new Set((editFirst ? [bot.editTargetId, key.id] : [key.id, bot.editTargetId]).filter((id) => !!id))
  ];
  const botJid = jidNormalizedUser(bot.author);
  if (!targetSenders.length || !msgIds.length || !botJid) {
    return fail("invalid-envelope", kind, targetKey);
  }
  const candidates = [];
  for (const sender of targetSenders) {
    for (const msgId of msgIds) {
      candidates.push({ msgId, targetSender: sender, botJid });
    }
  }
  let decrypted;
  try {
    decrypted = messageSecretCrypto.decryptBotMessage(encPayload, encIv, secret, candidates);
  } catch (error) {
    return fail("decrypt-failed", kind, targetKey, error);
  }
  let message;
  try {
    message = proto.Message.decode(decrypted.plaintext);
  } catch (error) {
    return fail("decode-failed", kind, targetKey, error);
  }
  const used = candidates[decrypted.index];
  return {
    ok: true,
    kind,
    message,
    targetKey,
    usedJids: { original: used.targetSender, addon: used.botJid },
    plaintext: decrypted.plaintext
  };
}
export {
  MESSAGE_EDIT_WINDOW_SECONDS,
  SECRET_ENC_TYPE,
  buildAddonJidCandidates,
  decryptMessageAddon,
  getMessageAddonEnvelope,
  getMessageAddonKind,
  getMessageSecret,
  makeAddonParentLookup,
  toMessageSecretBytes
};
