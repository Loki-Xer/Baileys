import type { proto } from '../../WAProto/index.js';
import type { MessageContentGenerationOptions, StickerPackOptions } from '../Types/index.js';
export declare const MAX_STICKERS_PER_PACK = 60;
export declare const prepareStickerPackMessage: (pack: StickerPackOptions, options: MessageContentGenerationOptions) => Promise<proto.Message.IStickerPackMessage>;
