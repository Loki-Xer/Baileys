import { downloadContentFromMessage } from './messages-media.js';
const WA_ORIGIN = 'https://web.whatsapp.com';
const toBuffer = (v) => (typeof v === 'string' ? Buffer.from(v, 'base64') : v ? Buffer.from(v) : undefined);

export const fetchStickerPack = async (packId, { lang = 'en', timeoutMs = 20000 } = {}) => {
    if (!packId || typeof packId !== 'string') {
        throw new Error('packId is required');
    }
    const url = `https://static.whatsapp.net/sticker?lottie=1&cat=sticker_pack_data&id=${encodeURIComponent(packId)}&lg=${encodeURIComponent(lang)}`;
    const res = await fetch(url, {
        headers: { Origin: WA_ORIGIN, Referer: `${WA_ORIGIN}/` },
        signal: AbortSignal.timeout(timeoutMs)
    });
    if (!res.ok) {
        throw new Error(`sticker pack fetch failed with status ${res.status}`);
    }
    const packs = await res.json();
    if (!Array.isArray(packs) || !packs.length) {
        throw new Error('no sticker pack found in response');
    }
    return packs[0];
};
/** Download + decrypt one sticker from a pack returned by fetchStickerPack. Returns a Buffer. */
export const downloadStickerPackItem = async (item) => {
    const stream = await downloadContentFromMessage({
        mediaKey: toBuffer(item['media-key']),
        directPath: item['direct-path'],
        url: item.url
    }, 'sticker');
    const chunks = [];
    for await (const chunk of stream) {
        chunks.push(chunk);
    }
    return Buffer.concat(chunks);
};

export const downloadStickerPack = async (packId, { limit, ...opts } = {}) => {
    const pack = await fetchStickerPack(packId, opts);
    const items = limit ? pack.stickers.slice(0, limit) : pack.stickers;
    const stickers = [];
    for (const item of items) {
        stickers.push({
            buffer: await downloadStickerPackItem(item),
            emojis: item.emojis || [],
            mimetype: item.mimetype,
            animated: !!pack.animated
        });
    }
    return { pack, stickers };
};
