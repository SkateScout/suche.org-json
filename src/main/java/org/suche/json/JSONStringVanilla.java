package org.suche.json;

import org.suche.json.JSONString.JSONStringProvider;

final class JSONStringVanilla implements JSONStringProvider {
	// Lookup table for ASCII characters (0-127).
	// 0  = Safe ASCII character (can be copied directly)
	// -1 = Unicode control character requiring \ u00XX escaping
	// >0 = Direct escape character (e.g., 'n' for \n)
	// Does not encode Valid JSON '<', '>', '&', U+2028 and U+2029 this break Javascript if embeded.

	static final JSONStringVanilla INSTANCE = new JSONStringVanilla();
	static final long[] LATIN1_TABLE = JSONString.LATIN1_TABLE;

	@Override public long encodeChunk(final String s, int sOff, final int sLen, final byte[] dst, int dstOff, final int dstLen) {
		final var startS     = sOff;
		final var startD     = dstOff;
		final var safeLimitD = dstLen - 24; // 24-byte safety margin for 8-byte accumulator writes + final flush
		while (sOff < sLen && dstOff < safeLimitD) {
			// 1. FAST PATH: SWAR 4-byte unrolled loop for clean ASCII runs
			final var runLimit = sOff + Math.min(sLen - sOff, safeLimitD - dstOff);
			final var unrollLimit = runLimit - 3;
			while (sOff < unrollLimit) {
				final var c0 = s.charAt(sOff    );
				final var c1 = s.charAt(sOff + 1);
				final var c2 = s.charAt(sOff + 2);
				final var c3 = s.charAt(sOff + 3);
				if ((c0 | c1 | c2 | c3) >= 128) break;

				final var packed = c0 | c1 << 8 | c2 << 16 | c3 << 24;
				final var qXor = packed ^ 0x22222222;
				final var bXor = packed ^ 0x5C5C5C5C;
				final var bad  = (qXor - 0x01010101 & ~qXor | bXor - 0x01010101 & ~bXor | packed - 0x20202020) & 0x80808080;
				if (bad != 0) break;

				// Execute a single 32-bit write
				JSONString.INT_VIEW.set(dst, dstOff, packed);
				sOff   += 4;
				dstOff += 4;
			}

			// Copy remaining 0..3 clean ASCII bytes before the offending character or runLimit
			while (sOff < runLimit) {
				final var c = s.charAt(sOff);
				if ((char) (c - 32) > 95 || c == '"' || c == '\\') {
					break;
				}
				dst[dstOff++] = (byte) c;
				sOff++;
			}
			if (sOff >= runLimit) break;

			// 2. UNIFIED ACCUMULATOR (Latin1 + Escapes + UTF-16)
			var acc = 0L;
			var accLen = 0;
			var c = s.charAt(sOff);
			while (dstOff < safeLimitD) {
				// Flush when the accumulator needs space for UTF-16 (up to 4 bytes)
				if (accLen > 4) {
					JSONString.LONG_VIEW.set(dst, dstOff, acc);
					dstOff += accLen;
					acc = 0;
					accLen = 0;
				}
				final var d = c >>> 8;
				sOff++;
				if (d < 8) {
					if (d == 0) {
						final var entry = LATIN1_TABLE[c];
						final var len = (int) (entry >>> 56);
						if (accLen + len > 8) {
							JSONString.LONG_VIEW.set(dst, dstOff, acc);
							dstOff += accLen;
							acc = 0;
							accLen = 0;
						}
						acc |= (entry & 0x00FFFFFFFFFFFFFFL) << (accLen << 3);
						accLen += len;
					} else {
						final var utf8 = 0xC0L | c >> 6
								|       (0x80L | c & 0x3F) << 8;
						acc |= utf8 << (accLen << 3);
						accLen += 2;
					}
				} else if ((d & 0xF8) != 0xD8) {
					final var utf8 = 0xE0L |  c >> 12
								|       (0x80L | c >> 6 & 0x3F) << 8
								|       (0x80L | c & 0x3F) << 16;
						acc |= utf8 << (accLen << 3);
						accLen += 3;
				} else {
					var validSurrogate = false;
					if ((d & 0x4) == 0 && sOff < sLen) {
						final var low = s.charAt(sOff);
						if ((low & 0xFC00) == 0xDC00) {
							final var cp = (c << 10) + low - 0x35FDC00;
							final var utf8 = 0xF0L | cp >> 18
									|       (0x80L | cp >> 12 & 0x3F) << 8
									|       (0x80L | cp >> 6  & 0x3F) << 16
									|       (0x80L | cp & 0x3F) << 24;
							acc |= utf8 << (accLen << 3);
							accLen += 4;
							sOff++;
							validSurrogate = true;
						}
					}
					if (!validSurrogate) {
						// Invalid char only ? to safe extra bytes that would be required with U+FFFD
						acc |= (long) '?' << (accLen << 3);
						accLen++;
					}
				}
				if (sOff >= sLen) break;

				// Load next character
				c = s.charAt(sOff);

				// Only jump back into SWAR fast-path if enough clean ASCII characters remain
				if ((char) (c - 32) <= 95 && c != '"' && c != '\\' && sLen - sOff > 16) {
					if (accLen > 0) {
						JSONString.LONG_VIEW.set(dst, dstOff, acc);
						dstOff += accLen;
						accLen = 0;
					}
					break;
				}
			}

			// Final flush of the accumulator when reaching string end or buffer limit
			if (accLen > 0) {
				JSONString.LONG_VIEW.set(dst, dstOff, acc);
				dstOff += accLen;
			}
		}
		// No tail-loop needed; caller flushes OutputStream and re-invokes if sOff < sLen
		return (long) (sOff - startS) << 32 | dstOff - startD & 0xFFFFFFFFL;
	}
}