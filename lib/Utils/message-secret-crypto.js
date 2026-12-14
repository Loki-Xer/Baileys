import { createCipheriv, createDecipheriv, hkdfSync } from "crypto";
const GCM_IV_LENGTH = 12;
const GCM_TAG_LENGTH = 16;
const MESSAGE_SECRET_LENGTH = 32;
const BOT_MESSAGE_INFO = "Bot Message";
const AAD_USE_CASES = /* @__PURE__ */ new Set(["Poll Vote", "Event Response"]);
const assertSecret = (secret) => {
  if (secret.length !== MESSAGE_SECRET_LENGTH) {
    throw new Error(`invalid messageSecret size: expected ${MESSAGE_SECRET_LENGTH}, got ${secret.length}`);
  }
};
const assertEnvelope = (iv, payload) => {
  if (iv.length !== GCM_IV_LENGTH) {
    throw new Error(`invalid IV size: expected ${GCM_IV_LENGTH}, got ${iv.length}`);
  }
  if (payload.length < GCM_TAG_LENGTH) {
    throw new Error(`encrypted payload too short: need at least ${GCM_TAG_LENGTH} bytes, got ${payload.length}`);
  }
};
const hkdf32 = (ikm, info) => new Uint8Array(hkdfSync("sha256", ikm, Buffer.alloc(32), Buffer.from(info), 32));
const gcmSeal = (key, iv, aad, plaintext) => {
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  if (aad) cipher.setAAD(Buffer.from(aad));
  return new Uint8Array(Buffer.concat([cipher.update(plaintext), cipher.final(), cipher.getAuthTag()]));
};
const gcmOpen = (key, iv, aad, payload) => {
  const decipher = createDecipheriv("aes-256-gcm", key, iv);
  decipher.setAuthTag(payload.subarray(payload.length - GCM_TAG_LENGTH));
  if (aad) decipher.setAAD(Buffer.from(aad));
  return new Uint8Array(
    Buffer.concat([decipher.update(payload.subarray(0, payload.length - GCM_TAG_LENGTH)), decipher.final()])
  );
};
const addonAad = (useCase, stanzaId, addonSender) => AAD_USE_CASES.has(useCase) ? `${stanzaId}\0${addonSender}` : "";
const nodeMessageSecretCrypto = {
  deriveAddonKey(messageSecret, stanzaId, originalSender, addonSender, useCase) {
    assertSecret(messageSecret);
    return hkdf32(messageSecret, stanzaId + originalSender + addonSender + useCase);
  },
  encryptAddon(plaintext, messageSecret, iv, stanzaId, { originalSender, addonSender }, useCase) {
    if (iv.length !== GCM_IV_LENGTH) {
      throw new Error(`invalid IV size: expected ${GCM_IV_LENGTH}, got ${iv.length}`);
    }
    const key = this.deriveAddonKey(messageSecret, stanzaId, originalSender, addonSender, useCase);
    return gcmSeal(key, iv, addonAad(useCase, stanzaId, addonSender), plaintext);
  },
  decryptAddon(encPayload, iv, messageSecret, stanzaId, candidates, useCase) {
    assertEnvelope(iv, encPayload);
    assertSecret(messageSecret);
    if (!candidates.length) throw new Error("no JID candidates supplied");
    for (const [index, { originalSender, addonSender }] of candidates.entries()) {
      const key = this.deriveAddonKey(messageSecret, stanzaId, originalSender, addonSender, useCase);
      try {
        return { plaintext: gcmOpen(key, iv, addonAad(useCase, stanzaId, addonSender), encPayload), index };
      } catch {
      }
    }
    throw new Error("GCM tag verification failed");
  },
  deriveBotMessageKey(messageSecret, { msgId, targetSender, botJid }) {
    assertSecret(messageSecret);
    return hkdf32(hkdf32(messageSecret, BOT_MESSAGE_INFO), msgId + targetSender + botJid);
  },
  encryptBotMessage(plaintext, messageSecret, iv, candidate) {
    if (iv.length !== GCM_IV_LENGTH) {
      throw new Error(`invalid IV size: expected ${GCM_IV_LENGTH}, got ${iv.length}`);
    }
    const key = this.deriveBotMessageKey(messageSecret, candidate);
    return gcmSeal(key, iv, `${candidate.msgId}\0${candidate.botJid}`, plaintext);
  },
  decryptBotMessage(encPayload, iv, messageSecret, candidates) {
    assertEnvelope(iv, encPayload);
    assertSecret(messageSecret);
    if (!candidates.length) throw new Error("no JID candidates supplied");
    for (const [index, candidate] of candidates.entries()) {
      const key = this.deriveBotMessageKey(messageSecret, candidate);
      try {
        return { plaintext: gcmOpen(key, iv, `${candidate.msgId}\0${candidate.botJid}`, encPayload), index };
      } catch {
      }
    }
    throw new Error("GCM tag verification failed");
  }
};
const wasmMessageSecretCrypto = void 0;
const messageSecretCrypto = nodeMessageSecretCrypto;
export {
  messageSecretCrypto,
  nodeMessageSecretCrypto,
  wasmMessageSecretCrypto
};
