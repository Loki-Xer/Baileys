export interface StickerPackItem {
    'media-key': string;
    'enc-file-hash': string;
    'file-hash': string;
    'direct-path': string;
    url?: string;
    'file-size'?: number;
    mimetype: string;
    height?: number;
    width?: number;
    emojis?: string[];
    'accessibility-text'?: string;
    [key: string]: any;
}
export interface StickerPackData {
    'sticker-pack-id': string;
    name: string;
    publisher: string;
    description?: string;
    animated?: number;
    lottie?: number;
    'tray-image-id'?: string;
    stickers: StickerPackItem[];
    [key: string]: any;
}
export declare const fetchStickerPack: (packId: string, opts?: { lang?: string; timeoutMs?: number }) => Promise<StickerPackData>;
export declare const downloadStickerPackItem: (item: StickerPackItem) => Promise<Buffer>;
export declare const downloadStickerPack: (packId: string, opts?: { limit?: number; lang?: string; timeoutMs?: number }) => Promise<{
    pack: StickerPackData;
    stickers: { buffer: Buffer; emojis: string[]; mimetype: string; animated: boolean }[];
}>;
