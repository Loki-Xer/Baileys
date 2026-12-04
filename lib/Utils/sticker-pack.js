import { inflateRawSync } from 'zlib';
import { downloadContentFromMessage } from './messages-media.js';

const WA_ORIGIN = 'https://web.whatsapp.com';
const DEFAULT_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';
const toBuffer = (v) => (typeof v === 'string' ? Buffer.from(v, 'base64') : v ? Buffer.from(v) : undefined);

const streamToBuffer = async (stream) => {
    const chunks = [];
    for await (const chunk of stream) {
        chunks.push(chunk);
    }
    return Buffer.concat(chunks);
};

/** Fetch sticker pack metadata (name, publisher, sticker list + keys) by pack id. */
export const fetchStickerPack = async (packId, { lang = 'en', timeoutMs = 20000, userAgent = DEFAULT_UA } = {}) => {
    if (!packId || typeof packId !== 'string') {
        throw new Error('packId is required');
    }
    const url = `https://static.whatsapp.net/sticker?lottie=1&cat=sticker_pack_data&id=${encodeURIComponent(packId)}&lg=${encodeURIComponent(lang)}`;
    const res = await fetch(url, {
        headers: { Origin: WA_ORIGIN, Referer: `${WA_ORIGIN}/`, 'User-Agent': userAgent },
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
    if (!item) {
        throw new Error('sticker item is required');
    }
    const stream = await downloadContentFromMessage({
        mediaKey: toBuffer(item['media-key']),
        directPath: item['direct-path'],
        url: item.url
    }, 'sticker');
    return streamToBuffer(stream);
};

/**
 * Download every sticker of a pack by id, or from a received stickerPackMessage.
 * opts: { limit, concurrency = 4, lang, timeoutMs, userAgent }
 */
export const downloadStickerPack = async (packId, { limit, concurrency = 4, ...opts } = {}) => {
    // a received stickerPackMessage (or WAMessage containing one) -> download the zip and extract
    if (packId && typeof packId === 'object') {
        const res = await extractStickerPackMessage(packId);
        return limit ? { ...res, stickers: res.stickers.slice(0, limit) } : res;
    }
    const pack = await fetchStickerPack(packId, opts);
    const items = limit ? pack.stickers.slice(0, limit) : pack.stickers;
    const results = new Array(items.length);
    const failed = [];
    let next = 0;
    const worker = async () => {
        while (next < items.length) {
            const i = next++;
            const item = items[i];
            try {
                results[i] = {
                    buffer: await downloadStickerPackItem(item),
                    emojis: item.emojis || [],
                    mimetype: item.mimetype,
                    animated: !!pack.animated
                };
            }
            catch (error) {
                failed.push({ index: i, error: error?.message || String(error) });
            }
        }
    };
    await Promise.all(Array.from({ length: Math.max(1, Math.min(concurrency, items.length || 1)) }, worker));
    return { pack, stickers: results.filter(Boolean), failed };
};

/**
 * Download a received stickerPackMessage (the whole pack as one encrypted zip).
 * Accepts the stickerPackMessage object itself, or a full message / WAMessage containing it.
 * Returns a Buffer (zip).
 */
export const downloadStickerPackMessage = async (message) => {
    const m = message?.message?.stickerPackMessage || message?.stickerPackMessage || message;
    if (!m?.mediaKey || !m?.directPath) {
        throw new Error('not a valid stickerPackMessage (mediaKey / directPath missing)');
    }
    const stream = await downloadContentFromMessage({
        mediaKey: m.mediaKey,
        directPath: m.directPath
    }, 'sticker-pack');
    return streamToBuffer(stream);
};

/** Minimal dependency-free ZIP reader (stored + deflate). Returns [{ name, data }]. */
export const unzipBuffer = (buf) => {
    let eocd = -1;
    for (let i = buf.length - 22; i >= Math.max(0, buf.length - 65557); i--) {
        if (buf.readUInt32LE(i) === 0x06054b50) {
            eocd = i;
            break;
        }
    }
    if (eocd < 0) {
        throw new Error('invalid zip: end of central directory not found');
    }
    const total = buf.readUInt16LE(eocd + 10);
    let off = buf.readUInt32LE(eocd + 16);
    const files = [];
    for (let n = 0; n < total; n++) {
        if (buf.readUInt32LE(off) !== 0x02014b50) {
            throw new Error('invalid zip: bad central directory entry');
        }
        const method = buf.readUInt16LE(off + 10);
        const compSize = buf.readUInt32LE(off + 20);
        const nameLen = buf.readUInt16LE(off + 28);
        const extraLen = buf.readUInt16LE(off + 30);
        const commentLen = buf.readUInt16LE(off + 32);
        const localOff = buf.readUInt32LE(off + 42);
        const name = buf.toString('utf8', off + 46, off + 46 + nameLen);
        off += 46 + nameLen + extraLen + commentLen;
        if (name.endsWith('/')) {
            continue;
        }
        if (buf.readUInt32LE(localOff) !== 0x04034b50) {
            throw new Error('invalid zip: bad local header');
        }
        const start = localOff + 30 + buf.readUInt16LE(localOff + 26) + buf.readUInt16LE(localOff + 28);
        const raw = buf.subarray(start, start + compSize);
        let data;
        if (method === 0) {
            data = Buffer.from(raw);
        }
        else if (method === 8) {
            data = inflateRawSync(raw);
        }
        else {
            throw new Error(`unsupported zip compression method ${method}`);
        }
        files.push({ name, data });
    }
    return files;
};

/**
 * Download a received stickerPackMessage and extract every sticker from its zip.
 * Returns { pack, stickers: [{ buffer, fileName, emojis, mimetype, animated }], tray, failed }
 */
export const extractStickerPackMessage = async (message) => {
    const m = message?.message?.stickerPackMessage || message?.stickerPackMessage || message;
    const zip = await downloadStickerPackMessage(m);
    const files = unzipBuffer(zip);
    const byName = new Map(files.map((f) => [f.name.split('/').pop(), f.data]));
    const stickers = [];
    const failed = [];
    (m.stickers || []).forEach((st, index) => {
        const data = byName.get(st.fileName);
        if (!data) {
            failed.push({ index, error: `file ${st.fileName} not found in zip` });
            return;
        }
        stickers.push({
            buffer: data,
            fileName: st.fileName,
            emojis: st.emojis || [],
            mimetype: st.mimetype || 'image/webp',
            animated: !!st.isAnimated
        });
    });
    const tray = m.trayIconFileName ? byName.get(m.trayIconFileName) : undefined;
    const pack = {
        'sticker-pack-id': m.stickerPackId,
        name: m.name,
        publisher: m.publisher,
        description: m.packDescription,
        stickers: m.stickers || [],
        files: files.map((f) => f.name)
    };
    return { pack, stickers, tray, failed };
};
