import { lookup } from 'dns/promises';
import { isIP } from 'net';
import { prepareWAMessageMedia } from './messages.js';
import { extractImageThumb, getHttpStream } from './messages-media.js';
const THUMBNAIL_WIDTH_PX = 192;
// SECURITY: block link previews that point at private / local network addresses (SSRF)
const isPrivateIPv4 = (ip) => {
    const [a, b] = ip.split('.').map(Number);
    return (a === 0 ||
        a === 10 ||
        a === 127 ||
        (a === 100 && b >= 64 && b <= 127) ||
        (a === 169 && b === 254) ||
        (a === 172 && b >= 16 && b <= 31) ||
        (a === 192 && b === 168) ||
        (a === 192 && b === 0) ||
        (a === 198 && (b === 18 || b === 19)) ||
        a >= 224);
};
const isPrivateIP = (ip) => {
    const v = isIP(ip);
    if (v === 4) {
        return isPrivateIPv4(ip);
    }
    if (v === 6) {
        const l = ip.toLowerCase();
        if (l === '::' || l === '::1') {
            return true;
        }
        if (l.startsWith('::ffff:')) {
            const mapped = l.slice(7);
            return isIP(mapped) === 4 ? isPrivateIPv4(mapped) : true;
        }
        return l.startsWith('fc') || l.startsWith('fd') || /^fe[89ab]/.test(l);
    }
    return true;
};
export const isSafePublicUrl = async (rawUrl) => {
    try {
        const u = new URL(rawUrl);
        if (u.protocol !== 'http:' && u.protocol !== 'https:') {
            return false;
        }
        const host = u.hostname.replace(/^\[|\]$/g, '');
        if (host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.internal')) {
            return false;
        }
        if (isIP(host)) {
            return !isPrivateIP(host);
        }
        const addrs = await lookup(host, { all: true });
        return addrs.length > 0 && addrs.every(a => !isPrivateIP(a.address));
    }
    catch {
        return false;
    }
};
/** Fetches an image and generates a thumbnail for it */
const getCompressedJpegThumbnail = async (url, { thumbnailWidth, fetchOpts }) => {
    const maxSize = 10 * 1024 * 1024; // 10MB
    const stream = await getHttpStream(url, { ...fetchOpts, maxContentLength: maxSize });
    const result = await extractImageThumb(stream, thumbnailWidth, maxSize);
    return result;
};
/**
 * Given a piece of text, checks for any URL present, generates link preview for the same and returns it
 * Return undefined if the fetch failed or no URL was found
 * @param text first matched URL in text
 * @returns the URL info required to generate link preview
 */
export const getUrlInfo = async (text, opts = {
    thumbnailWidth: THUMBNAIL_WIDTH_PX,
    fetchOpts: { timeout: 3000 }
}) => {
    try {
        // retries
        let retries = 0;
        const maxRetry = 5;
        const { getLinkPreview } = await import('link-preview-js');
        let previewLink = text;
        if (!text.startsWith('https://') && !text.startsWith('http://')) {
            previewLink = 'https://' + previewLink;
        }
        if (!(await isSafePublicUrl(previewLink))) {
            return undefined;
        }
        const info = await getLinkPreview(previewLink, {
            ...opts.fetchOpts,
            followRedirects: 'follow',
            handleRedirects: (baseURL, forwardedURL) => {
                // redirect targets are re-checked by hostname match below (same host only)
                const urlObj = new URL(baseURL);
                const forwardedURLObj = new URL(forwardedURL);
                if (retries >= maxRetry) {
                    return false;
                }
                if (forwardedURLObj.hostname === urlObj.hostname ||
                    forwardedURLObj.hostname === 'www.' + urlObj.hostname ||
                    'www.' + forwardedURLObj.hostname === urlObj.hostname) {
                    retries++;
                    return true;
                }
                else {
                    return false;
                }
            },
            headers: opts.fetchOpts?.headers
        });
        if (info && 'title' in info && info.title) {
            let [image] = info.images;
            if (image && !(await isSafePublicUrl(image))) {
                image = undefined;
            }
            const urlInfo = {
                'canonical-url': info.url,
                'matched-text': text,
                title: info.title,
                description: info.description,
                originalThumbnailUrl: image
            };
            if (opts.uploadImage && image) {
                try {
                    const { imageMessage } = await prepareWAMessageMedia({ image: { url: image } }, {
                        upload: opts.uploadImage,
                        mediaTypeOverride: 'thumbnail-link',
                        options: opts.fetchOpts
                    });
                    urlInfo.jpegThumbnail = imageMessage?.jpegThumbnail ? Buffer.from(imageMessage.jpegThumbnail) : undefined;
                    urlInfo.highQualityThumbnail = imageMessage || undefined;
                }
                catch (error) {
                    opts.logger?.debug({ err: error.stack, url: previewLink }, 'error in generating thumbnail');
                }
            }
            else {
                try {
                    urlInfo.jpegThumbnail = image ? (await getCompressedJpegThumbnail(image, opts)).buffer : undefined;
                }
                catch (error) {
                    opts.logger?.debug({ err: error.stack, url: previewLink }, 'error in generating thumbnail');
                }
            }
            return urlInfo;
        }
    }
    catch (error) {
        if (!error.message.includes('receive a valid')) {
            throw error;
        }
    }
};
//# sourceMappingURL=link-preview.js.map
