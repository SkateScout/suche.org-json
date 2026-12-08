package org.suche.json;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Array;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

public final class JsonOutputStream implements AutoCloseable {
	public enum Flags { printNull, printFalse, printEmpty, printOneFractional, printThreeFractional, enumObject }
	private static final Supplier<Object> ERROR = () -> { throw new IllegalStateException("Cyclic reference"); };
	private static final java.lang.invoke.VarHandle SHORT_VIEW = JSONStringAddOpens.SHORT_VIEW;
	private static final java.lang.invoke.VarHandle INT_VIEW = JSONStringAddOpens.INT_VIEW;
	private static final short[] DIGITS_S = new short[100];
	static {  for (var i = 0; i < 100; i++) { final var tens = i / 10 + '0'; final var ones = i % 10 + '0'; DIGITS_S[i] = (short) (ones << 8 | tens); } }
	private static final int        BUFFER_SIZE = 128 * 1024;
	private static final ObjectPool<JsonOutputStream> STREAM_POOL = new ObjectPool<>(64, JsonOutputStream::new);
	private static final short      COMMA_QUOTE        = 0x222C;
	private static final short      QUOTE_COLON        = 0x3A22;
	private static final short      EMPTY_ARRAY        = 0x5D5B;
	private static final int        TRUE_MAGIC         = 0x65757274;
	private static final int        FALSE_MAGIC        = 0x736C6166;
	private static final int        NULL_MAGIC         = 0x6C6C756E;
	private static final byte[]     MIN_INT            = "-2147483648".getBytes();
	private static final byte[]     MIN_LONG           = "-9223372036854775808".getBytes();
	private static final long[]     POW10_L            = { 1L, 10L, 100L, 1000L, 10000L, 100000L, 1000000L, 10000000L, 100000000L, 1000000000L, 10000000000L,
			100000000000L, 1000000000000L, 10000000000000L, 100000000000000L, 1000000000000000L, 10000000000000000L, 100000000000000000L, 1000000000000000000L };
	private static final Object     EXHAUSTED   = new Object();
	private static final byte       TYPE_COL           = 2;
	private static final byte       TYPE_RECORD        = 3;
	private static final byte       TYPE_ARRAY         = 4;
	private static final byte       TYPE_LIST          = 5;
	private static final byte       TYPE_COMPACT_MAP   = 6;
	private static final byte       TYPE_OBJ_ARRAY     = 7;
	private static final byte       TYPE_POOLED_MAP    = 8;
	public  static final int        SKIP_NULL          = 1 << Flags.printNull         .ordinal();
	public  static final int        SKIP_FALSE         = 1 << Flags.printFalse        .ordinal();
	public  static final int        SKIP_EMPTY         = 1 << Flags.printEmpty        .ordinal();
	public  static final int        ENUM_OBJECT        = 1 << Flags.enumObject        .ordinal();
	public  static final int        PRINT_1_FRACTIONAL = 1 << Flags.printOneFractional.ordinal();
	public  static final int        PRINT_3_FRACTIONAL = 1 << Flags.printOneFractional.ordinal();
	private static final byte[]     ZEROS = {'0','0','0','0','0','0','0','0','0'};
	private static final int[]      POW10 = { 1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000 };
	private static final byte[]     ENUM_OBJECT_A = "{\"__enum__\":".getBytes();
	private static final byte[]     ENUM_OBJECT_B = ",\"value\":".getBytes();
	private static final int        KEY_CACHE_SIZE = 1<<12;
	private static final int        KEY_CACHE_MASK = KEY_CACHE_SIZE - 1;
	private static final StringHash INTERNING  = System::identityHashCode;
	private static final StringHash EXTSTRING  = String::hashCode;
	private static final Object     DEFAULTOBJ = new Object();

	static final class CTX {
		byte   type;
		Object obj;
		Object meta;
		int    idx;
		int    len;

		void set(final byte pType, final Object pObj, final Object pMeta, final int pLen) {
			this.type = pType;
			this.obj  = pObj;
			this.meta = pMeta;
			this.idx  = 0;
			this.len  = pLen;
		}

		void clear() { this.obj = null; this.meta = null; }
	}

	static final class CtxStack {
		private final CTX[] stack64 = new CTX[64];
		CTX[] stack  = stack64;
		int depth = -1;
		CtxStack() { for (var i = 0; i < 64; i++) stack[i] = new CTX(); }

		void push(final byte type, final Object obj, final Object meta, final int len) {
			if (++depth >= stack.length) {
				final var oldLen = stack.length;
				stack = Arrays.copyOf(stack, oldLen * 2);
				for (var i = oldLen; i < stack.length; i++) stack[i] = new CTX();
			}
			stack[depth].set(type, obj, meta, len);
		}

		void clear() {
			for (var i = 0; i <= depth; i++) stack[i].clear();
			stack = stack64;
			depth = -1;
		}
	}

	private static final class MapDumper implements BiConsumer<Object, Object> {
		Object[] target;
		int      idx;
		@Override public void accept(final Object k, final Object v) { target[idx++] = k; target[idx++] = v; }
	}

	private              InternalEngine   engine;				// Engine
	private              boolean          hasCoreTransformer;	// Engine
	private              TimeFormat       timeFormat;			// Engine
	private              boolean          skipNull  ;			// Engine
	private              boolean          skipFalse ;			// Engine
	private              boolean          skipEmpty ;			// Engine
	private              boolean          skip0     ;			// Engine
	private              boolean          enumObject;			// Engine
	private              int              fractionalLimit;		// Engine

	private        final byte[]           buffer         = new byte[BUFFER_SIZE];
	private        final MapDumper        mapDumper      = new MapDumper();
	private        final CtxStack         stack          = new CtxStack();
	private        final Supplier<Object> cycleMarker    = ERROR;
	private        final Object[][]       arrayPool      = new Object[32][];
	private        final String[]         keyCacheKeys   = new String[KEY_CACHE_SIZE];
	private        final byte[][]         keyCacheVals   = new byte[KEY_CACHE_SIZE][];
	private              int              pos       = 0;
	private              OutputStream     out       ;
	private              boolean          commaNeeded;
	private              int              arrayPoolSize   = 0;
	private              int              mapDepth;

	Object[] takeArray(final int minCapacity) {
		if (arrayPoolSize > 0) {
			final var arr = arrayPool[--arrayPoolSize];
			if (arr.length >= minCapacity) return arr;
		}
		return new Object[Math.max(16, minCapacity)];
	}

	void returnArray(final Object[] arr) {
		if (arr.length > 2048) return;
		if (arrayPoolSize < arrayPool.length) { Arrays.fill(arr, null); arrayPool[arrayPoolSize++] = arr; }
	}

	private void init0(final InternalEngine pEngine, final OutputStream pOut, final TimeFormat pTimeFormat) {
		this.engine             = pEngine;
		this.out                = pOut;
		this.pos                = 0;
		this.commaNeeded        = false;
		this.timeFormat         = pTimeFormat==null ? TimeFormatDefault.EPOCH_MILLIS : pTimeFormat;
		this.stack.depth        = -1;
		this.mapDepth           = 0;
		this.hasCoreTransformer = pEngine.hasCoreTransformer();
	}

	void init(final InternalEngine pEngine, final OutputStream pOut, final TimeFormat pTimeFormat, final Flags... flags) {
		init0(pEngine, pOut, pTimeFormat);
		var preSkipNull  = true;
		var preSkipFalse = true;
		var preSkipEmpty = true;
		var frac = 6;
		if(null!=flags)for(final var f:flags) switch(f) {
		case printNull            -> preSkipNull  = false;
		case printEmpty           -> preSkipEmpty = false;
		case printFalse           -> preSkipFalse = false;
		case printOneFractional   -> frac      = 1;
		case printThreeFractional -> frac      = 3;
		default                   -> JsonEngine.illegalStateException("Unsupported Flag");
		}
		this.skipNull        = preSkipNull ;
		this.skipFalse       = preSkipFalse;
		this.skipEmpty       = preSkipEmpty;
		this.fractionalLimit = frac;
	}

	private void init(final InternalEngine e, final OutputStream newOut, final TimeFormat pTimeFormat, final int flags) {
		init0(e, newOut, pTimeFormat);
		var frac = 6;
		this.skipNull  = (flags & SKIP_NULL  ) != 0;
		this.skipFalse = (flags & SKIP_FALSE ) != 0;
		this.skipEmpty = (flags & SKIP_EMPTY ) != 0;
		this.enumObject= (flags & ENUM_OBJECT) != 0;
		if ((flags & PRINT_1_FRACTIONAL) != 0) frac = 1;
		if ((flags & PRINT_3_FRACTIONAL) != 0) frac = 3;
		this.fractionalLimit = frac;
	}

	private JsonOutputStream() {}

	static JsonOutputStream of(final InternalEngine cfg, final OutputStream out, final TimeFormat timeFormat, final Flags... flags)  {
		final var s = STREAM_POOL.acquire();
		s.init(cfg, out, timeFormat, flags);
		return s;
	}

	static JsonOutputStream of(final InternalEngine cfg, final OutputStream out, final TimeFormat timeFormat, final int flags)  {
		final var s = STREAM_POOL.acquire();
		s.init(cfg, out, timeFormat, flags);
		return s;
	}

	static boolean isContainerType(final byte type) {
		return type == TYPE_COL || type == TYPE_LIST || type == TYPE_ARRAY || type == TYPE_OBJ_ARRAY;
	}

	interface ObjectWriter<T> { void accept(JsonOutputStream s, T v) throws IOException; }

	public interface TimeFormat  {
		void writeDate(JsonOutputStream s, Date     v) throws IOException;
		void writeTemp(JsonOutputStream s, Temporal v) throws IOException;
	}

	public enum TimeFormatDefault implements TimeFormat {
		ISO_STRING   ((s,v)-> s.writeTimestampasText(v.toInstant())
				,     JsonOutputStream::writeTimestampasText),
		EPOCH_MILLIS ((s,v)-> s.writeNumber((char)0, v.getTime())         , (s,v)-> s.writeNumber((char)0, java.time.Instant.from(v).toEpochMilli  ())),
		EPOCH_SECONDS((s,v)-> s.writeNumber((char)0, v.getTime() / 1000L) , (s,v)-> s.writeNumber((char)0, java.time.Instant.from(v).getEpochSecond())),
		;

		ObjectWriter<Date    > writeDate;
		ObjectWriter<Temporal> writeTemp;

		TimeFormatDefault(final ObjectWriter<Date> pWriteDate, final ObjectWriter<Temporal> pWriteTemp) {
			this.writeDate = pWriteDate;
			this.writeTemp = pWriteTemp;
		}

		@Override public void writeDate(final JsonOutputStream s, final Date     v) throws IOException { writeDate.accept(s, v); }
		@Override public void writeTemp(final JsonOutputStream s, final Temporal v) throws IOException { writeTemp.accept(s, v); }
	}

	private void write(final byte[] bytes) throws IOException {
		final var len   = bytes.length;
		final var space = buffer.length - pos;
		if (len <= space) {
			System.arraycopy(bytes, 0, buffer, pos, len);
			pos += len;
		} else {
			System.arraycopy(bytes, 0, buffer, pos, space);
			pos = buffer.length;
			flushBuffer();
			final var remaining = len - space;
			if (remaining >= buffer.length) out.write(bytes, space, remaining);
			else {
				System.arraycopy(bytes, space, buffer, 0, remaining);
				pos = remaining;
			}
		}
	}

	private void write(final byte   b) throws IOException {
		if (pos == buffer.length) flushBuffer();
		buffer[pos++] = b;
	}

	private void mayFlush(final int require) throws IOException { if (pos > 0 && pos + require > buffer.length) flushBuffer(); }
	private void flushBuffer       () throws IOException { if (pos > 0) { out.write(buffer, 0, pos); pos = 0; } }
	private void writeBaseAscii    (final String s, final int start, final int end) throws IOException { commaNeeded = true; for (var i = start; i < end; i++) write((byte) s.charAt(i)); }
	private void writeBaseAscii    (final char[] c, final int start, final int end) throws IOException { commaNeeded = true; for (var i = start; i < end; i++) write((byte) c[i]       ); }

	private void writeBaseAscii(final String s) throws IOException {
		commaNeeded = true;
		final var l = s.length();
		if (pos + l <= buffer.length) {
			for (var i = 0; i < l; i++) {
				buffer[pos++] = (byte) s.charAt(i);
			}
		} else {
			for (var i = 0; i < l; i++) write((byte) s.charAt(i));
		}
	}

	private void safeBoolean(final boolean b) {
		commaNeeded = true;
		if (b) {
			INT_VIEW.set(buffer, pos, TRUE_MAGIC);
			pos += 4;
		} else {
			INT_VIEW.set(buffer, pos, FALSE_MAGIC);
			buffer[pos + 4] = 'e';
			pos += 5;
		}
	}

	private void writeBoolean(final boolean b) throws IOException {
		if (pos + 5 > buffer.length) flushBuffer();
		safeBoolean(b);
	}

	private void safeNull() {
		commaNeeded = true;
		INT_VIEW.set(buffer, pos, NULL_MAGIC);
		pos += 4;
	}

	/** Called from JsonDateTime.java */
	void writeNull() throws IOException {
		if (pos + 4 > buffer.length) flushBuffer();
		safeNull();
	}

	private void writeEscapedString(final String s) throws IOException {
		if(s == null) { writeNull(); return; }
		commaNeeded = true;
		final var sLen = s.length();
		mayFlush(sLen+2);
		buffer[pos++] = '"';
		var sOff = 0;
		while (sOff < sLen) {
			final var res = JSONString.encodeChunk(s, sOff, sLen, buffer, pos, buffer.length);
			sOff += (int) (res >> 32);
			pos  += (int) res;
			if (sOff < sLen) flushBuffer();
		}
		if (pos == buffer.length) flushBuffer();
		buffer[pos++] = '"';
	}

	private void writeFractionalLimited(final String s) throws IOException {
		commaNeeded = true;
		if (fractionalLimit < 0) { writeBaseAscii(s); return; }
		final var dot = s.indexOf('.');
		if (dot == -1 || s.indexOf('e', dot) != -1 || s.indexOf('E', dot) != -1) { writeBaseAscii(s); return; }
		final var sLen = s.length();
		final var targetLimit = dot + 1 + fractionalLimit;
		if (targetLimit >= sLen) { writeBaseAscii(s, 0, getCleanLen(s, sLen, dot)); return; }
		final var chars = s.toCharArray();
		var carry = chars[targetLimit] >= '5';
		if (carry) {
			final var lastIdx = targetLimit - 1;
			for (var i = lastIdx; i >= 0; i--) {
				if (chars[i] != '.') {
					if (chars[i] < '9') { chars[i]++; carry = false; break; }
					chars[i] = '0';
				}
			}
			if (carry) {
				write((byte) '1');
				for (var i = 0; i < dot; i++) write((byte) '0');
				return;
			}
		}
		writeBaseAscii(chars, 0, getCleanLen(chars, targetLimit, dot));
	}

	private static int getCleanLen(final String s, int len, final int dotIdx) {
		while (len > dotIdx && (s.charAt(len - 1) == '0' || s.charAt(len - 1) == '.')) if (s.charAt(--len) == '.') break;
		return len;
	}

	private static int getCleanLen(final char[] c, int len, final int dotIdx) {
		while (len > dotIdx && (c[len - 1] == '0' || c[len - 1] == '.')) if (c[--len] == '.') break;
		return len;
	}

	private static int getDigits(final int v) {
		final var bitLength = 32 - Integer.numberOfLeadingZeros(v);
		final var guess = bitLength * 1233 >>> 12;
	return v >= POW10[guess] ? guess+1 : guess;
	}

	private static int getDigits(final long v) {
		final var bitLength = 64 - Long.numberOfLeadingZeros(v);
		final var guess = bitLength * 1233 >>> 12;
		return v >= POW10_L[guess] ? guess+1 : guess;
	}

	private void writeNumber(final char prefix, int val) throws IOException {
		commaNeeded = true;
		if (pos + 14 > buffer.length) flushBuffer();
		if (prefix != 0) buffer[pos++] = (byte) prefix;
		if (val == 0) { buffer[pos++] = '0'; return; }
		if (val == Integer.MIN_VALUE) {
			System.arraycopy(MIN_INT, 0, buffer, pos, MIN_INT.length);
			pos += MIN_INT.length; return;
		}
		if (val < 0) { buffer[pos++] = (byte) '-'; val = -val; }

		final var len = getDigits(val);
		var i = pos + len;
		pos = i;

		while (val >= 100) {
			final var q = val / 100;
			final var r = val - q * 100;
			val = q;
			SHORT_VIEW.set(buffer, i-=2, DIGITS_S[r]);
		}

		if (val < 10) buffer[--i] = (byte) ('0' + val);
		else SHORT_VIEW.set(buffer, i -= 2, DIGITS_S[val]);
	}

	private static final byte[] TRUE_BYTES  = "true".getBytes();
	private static final byte[] FALSE_BYTES = "false".getBytes();

	void writeBoolean(final char prefix, final boolean val) throws IOException {
		commaNeeded = true;
		if (pos + 8 > buffer.length) flushBuffer();
		final var w = val ? TRUE_BYTES : FALSE_BYTES;
		final var l = w.length;
		if (prefix != 0) buffer[pos++] = (byte) prefix;
		System.arraycopy(w, 0, buffer, pos, l);
		pos += l;
	}


	/** Called from JsonDateTime.java */
	void writeNumber(final char prefix, long val) throws IOException {
		if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) { writeNumber(prefix, (int) val); return; }
		commaNeeded = true;
		if (pos + 22 > buffer.length) flushBuffer();
		if(0 != prefix) buffer[pos++] = (byte)prefix;

		if (val == Long.MIN_VALUE) {
			final var len = MIN_LONG.length;
			System.arraycopy(MIN_LONG, 0, buffer, pos, len);
			pos += len;
			return;
		}
		if (val < 0) { buffer[pos++] = (byte) '-'; val = -val; }
		final var len = getDigits(val);
		var i = pos + len;
		pos = i;

		while (val >= 100) {
			final var q = val / 100;
			final var r = (int)(val - q * 100);
			val = q;
			SHORT_VIEW.set(buffer, i-=2, DIGITS_S[r]);
		}
		if (val < 10) buffer[--i] = (byte) ('0' + val);
		else SHORT_VIEW.set(buffer, i -= 2, DIGITS_S[(int)val]);
	}

	private void writeDouble(final char prefix, double d) throws IOException {
		commaNeeded = true;
		if (pos + 28 > buffer.length) flushBuffer();
		if(0 != prefix) buffer[pos++] = (byte)prefix;
		if (Double.isNaN(d) || Double.isInfinite(d)) {
			safeNull();
			return;
		}
		final var l = (long) d;
		if (d == l) { writeNumber((char)0, l); return; }
		var limit = fractionalLimit >= 0 ? fractionalLimit : 6;
		if (limit >= POW10_L.length) limit = POW10_L.length - 1;
		if (d >= 1e14 || d <= -1e14 || Math.abs(d) < 1e-4) { writeFractionalLimited(Double.toString(d)); return; }
		if (d < 0) {
			buffer[pos++] = '-';
			d = -d;
		}
		final var multiplier = POW10_L[limit];
		final var total      = (long) (d * multiplier + 0.5d);
		final var intPart    = total / multiplier;
		var fracPart = total % multiplier;
		writeNumber((char)0, intPart);
		if (fracPart == 0) return;
		buffer[pos++] = '.';
		final var zeros = limit - getDigits((int)fracPart);
		if (zeros > 0) {
			System.arraycopy(ZEROS, 0, buffer, pos, zeros);
			pos += zeros;
		}
		while (fracPart % 10 == 0) fracPart /= 10;
		writeNumber((char)0, fracPart);
	}

	/** Called from JsonDateTime.java */
	void writeTimestampasText(final Temporal t) throws IOException {
		commaNeeded = true;
		mayFlush(26);
		if (t == null) {
			safeNull();
			return;
		}
		final var inst = switch (t) {
		case final Instant        v -> v;
		case final LocalDate      v -> v.atStartOfDay(JsonDateTime.BERLIN).toInstant();
		case final LocalDateTime  v -> v.atZone(JsonDateTime.BERLIN).toInstant();
		case final ZonedDateTime  v -> v.toInstant();
		case final OffsetDateTime v -> v.toInstant();
		default                     -> throw JsonEngine.illegalStateException(t.getClass().getName());
		};
		final var utc = LocalDateTime.ofInstant(inst, ZoneOffset.UTC);
		buffer[pos++] = (byte)'"';
		final var year = utc.getYear();
		final var century = year / 100;
		final var decade  = year % 100;

		SHORT_VIEW.set(buffer, pos, DIGITS_S[century]); pos+=2;
		SHORT_VIEW.set(buffer, pos, DIGITS_S[decade ]); pos+=2;
		buffer[pos++] = (byte)'-';
		SHORT_VIEW.set(buffer, pos, DIGITS_S[utc.getMonthValue()]); pos+=2;
		buffer[pos++] = (byte)'-';
		write2(utc.getDayOfMonth());
		buffer[pos++] = (byte)'T';
		write2(utc.getHour());
		buffer[pos++] = (byte)':';
		write2(utc.getMinute());
		buffer[pos++] = (byte)':';
		write2(utc.getSecond());
		buffer[pos++] = (byte)'.';
		write3( utc.getNano() / 1_000_000);
		buffer[pos++] = (byte)'Z';
		buffer[pos++] = (byte)'"';
	}

	private void write3(final int val) {
		buffer[pos++] = (byte)('0' + val / 100);
		final var q = val % 100;
		SHORT_VIEW.set(buffer, pos, DIGITS_S[q]); pos+=2;
	}

	private void write2(final int q) {
		SHORT_VIEW.set(buffer,pos, DIGITS_S[q]); pos+=2;
	}

	private void safeEmptyArray() {
		SHORT_VIEW.set(buffer, pos, EMPTY_ARRAY);
		pos += 2;
		commaNeeded = true;
	}

	private void closeArray() throws IOException {
		if (pos == buffer.length) flushBuffer();
		buffer[pos++] = ']';
		commaNeeded = true;
	}

	private void writeEnum(final Enum<?> v) throws IOException {
		if(enumObject) {
			write(ENUM_OBJECT_A);
			writeEscapedString(v.getClass().getSimpleName());
			write(ENUM_OBJECT_B);
			writeEscapedString(v.name());
			write((byte)'}');
		} else {
			writeEscapedString(v.name());
		}
	}

	private void writeEscapedStringKey(final String s, final boolean comma) throws IOException {
		final var sLen = s.length();
		mayFlush(sLen + 5);
		if (comma) {
			SHORT_VIEW.set(buffer, pos, COMMA_QUOTE);
			pos += 2;
		} else {
			buffer[pos++] = '"';
		}
		var sOff = 0;
		while (sOff < sLen) {
			final var res = JSONString.encodeChunk(s, sOff, sLen, buffer, pos, buffer.length);
			sOff += (int) (res >> 32);
			pos  += (int) res;
			if (sOff < sLen) flushBuffer();
		}
		if (pos + 2 > buffer.length) flushBuffer();
		SHORT_VIEW.set(buffer, pos, QUOTE_COLON);
		pos += 2;
	}

	private static IOException wrongKeyType(final Object key) throws JSONException {
		throw JsonEngine.illegalStateException("Key must be STRING not "+(key == null ? "(null)" : key.getClass().getCanonicalName()));
	}

	interface StringHash { int apply(String v); }

	private void writeCachedMapKey(final int offset, final int idx) {
		final var cached = keyCacheVals[idx];
		final var encodedLen = cached.length - offset;
		System.arraycopy(cached, offset, buffer, pos, encodedLen);
		pos += encodedLen;
	}

	private void writeUncachedMapKey(final String str, final int sLen) {
		if (commaNeeded) { SHORT_VIEW.set(buffer, pos, COMMA_QUOTE); pos += 2; }
		else { buffer[pos++] = '"'; }
		pos += (int) JSONString.encodeChunk(str, 0, sLen, buffer, pos, buffer.length);
		SHORT_VIEW.set(buffer, pos, QUOTE_COLON); pos += 2;
	}

	private void writeMapKey(final Object key, final StringHash h) throws IOException {
		if (!(key instanceof final String str)) throw wrongKeyType(key);
		final var sLen = str.length();
		if (sLen > 40) { writeEscapedStringKey(str, commaNeeded); return; }
		// Fast-Path für leere Strings ("")
		mayFlush(sLen * 3 + 5);
		if (sLen == 0) {
			if (commaNeeded) buffer[pos++] = ',';
			buffer[pos++] = '"';
			buffer[pos++] = '"';
			buffer[pos++] = ':';
			return;
		}
		final var first = str.charAt(0);
		// Skip UUIDs and numeric IDs to avoid cache thrashing
		final var skipCache = first >= '0' && first <= '9' || sLen == 32 || sLen == 36 && str.charAt(8) == '-';
		if (skipCache) { writeUncachedMapKey(str, sLen); return; }
		final var offset = commaNeeded ? 0 : 1;
		var idx = h.apply(str) & KEY_CACHE_MASK;
		var k = keyCacheKeys[idx];
		if (k == key || key.equals(k)) { writeCachedMapKey(offset, idx); return; }
		if(null != k) {
			idx = idx + 1 & KEY_CACHE_MASK;
			k = keyCacheKeys[idx];
			if (k == key || key.equals(k)) { writeCachedMapKey(offset, idx); return; }
		}
		final var startPos = pos;
		writeUncachedMapKey(str, sLen);
		if(k != null) return;
		final var encodedLen = pos - startPos;
		final var cached     = new byte[encodedLen + offset];
		if (!commaNeeded) cached[0] = ',';
		System.arraycopy(buffer, startPos, cached, offset, encodedLen);
		// Insert or evict to prevent dead caches
		keyCacheKeys[idx] = str;
		keyCacheVals[idx] = cached;
	}

	private boolean push(final byte start, final byte type, final Object obj, final Object meta, final int len) throws IOException {
		if (handleCycle(obj)) return false;
		if (pos >= buffer.length - 1) flushBuffer();
		buffer[pos++] = start;
		commaNeeded = false;
		stack.push(type, obj, meta, len);
		return true;
	}

	private boolean isSkipped(final Object v) {
		return switch(v) {
		case null                  -> skipNull;
		case final String        t -> skipEmpty && t.isEmpty();
		case final Integer       t -> t==0 && skip0;
		case final Long          t -> t==0 && skip0;
		case final Double        t -> t==0 && skip0;
		case final Boolean       t -> skipFalse && !t;

		case final CompactList   t -> skipEmpty && t.isEmpty();
		case final CompactMap    t -> skipEmpty && t.size() == 0;
		case final Object[]      t -> skipEmpty && t.length == 0;
		case final Collection<?> t -> skipEmpty && t.isEmpty();
		case final Map<?, ?>     t -> skipEmpty && t.isEmpty();
		case final Record        t -> skipEmpty && engine.ofComplex(t.getClass()).length == 0;
		default                    -> (skipEmpty && v.getClass().isArray() && Array.getLength(v) == 0);
		};
	}

	private boolean isSkippedComplex(final Object v) {
		return switch(v) {
		case final CompactList   t -> skipEmpty && t.isEmpty();
		case final CompactMap    t -> skipEmpty && t.size() == 0;
		case final Object[]      t -> skipEmpty && t.length == 0;
		case final Collection<?> t -> skipEmpty && t.isEmpty();
		case final Map<?, ?>     t -> skipEmpty && t.isEmpty();
		case final Record        t -> skipEmpty && engine.ofComplex(t.getClass()).length == 0;
		default                    -> (skipEmpty && v.getClass().isArray() && Array.getLength(v) == 0);
		};
	}

	private boolean writePrimitiveInline(final char prefix, final Object val) throws IOException {
		if (pos + 64 > buffer.length) flushBuffer();
		if(prefix != 0) buffer[pos++] = (byte)prefix;
		var ret = true;
		switch(val) {
		case null            -> safeNull();
		case final String  t -> writeEscapedString(t);
		case final Integer t -> writeNumber       ((char)0, t);
		case final Long    t -> writeNumber       ((char)0, t);
		case final Boolean t -> safeBoolean       (         t);
		case final Double  t -> writeDouble       ((char)0, t);
		default              -> ret = false;
		}
		return ret;
	}

	private void writeComma() throws IOException {
		if (commaNeeded) {
			if (pos == buffer.length) flushBuffer();
			buffer[pos++] = ',';
		}
	}

	private void acceptMapEntry(final Object k, final Object rawVal) {
		try {
			if (rawVal == null) { if (!skipNull) { writeMapKey(k, EXTSTRING); writeNull(); } return; }
			final var val = hasCoreTransformer ? transform(rawVal) : rawVal;
			switch (val) {
			case null            -> { if (skipNull)                 return; writeMapKey(k, EXTSTRING); writeNull(); }
			case final String  s -> { if (skipEmpty && s.isEmpty()) return; writeMapKey(k, EXTSTRING); writeEscapedString(s); }
			case final Integer i -> { if (skip0     && i == 0     ) return; writeMapKey(k, EXTSTRING); writeNumber((char) 0, i); }
			case final Long    l -> { if (skip0     && l == 0L    ) return; writeMapKey(k, EXTSTRING); writeNumber((char) 0, l); }
			case final Boolean b -> { if (skipFalse && !b         ) return; writeMapKey(k, EXTSTRING); writeBoolean(b); }
			case final Double  d -> { if (skip0     && d == 0.0d  ) return; writeMapKey(k, EXTSTRING); writeDouble((char) 0, d); }
			default              -> { if (isSkippedComplex(val))    return; writeMapKey(k, EXTSTRING); writeObject(val); }
			}
		} catch (final IOException e) { throw new MyRuntimeException(e); }
	}

	private void acceptColEntry(final Object rawVal) {
		try {
			final var val = hasCoreTransformer ? transform(rawVal) : rawVal;
			switch (val) {
			case null            -> { if (skipNull                ) return; writeComma(); writeNull(); }
			case final String  s -> { if (skipEmpty && s.isEmpty()) return; writeComma(); writeEscapedString(s); }
			case final Integer i -> { if (skip0     && i == 0     ) return; writeNumber(commaNeeded ? ',' : (char) 0, i); }
			case final Long    l -> { if (skip0     && l == 0L    ) return; writeNumber(commaNeeded ? ',' : (char) 0, l); }
			case final Boolean b -> { if (skipFalse && !b         ) return; writeComma(); writeBoolean(b); }
			case final Double  d -> { if (skip0     && d == 0.0d  ) return; writeDouble(commaNeeded ? ',' : (char) 0, d); }
			default              -> { if (!isSkippedComplex(val)) { writeComma(); writeObject(val); } }
			}
		} catch (final IOException e) { throw new MyRuntimeException(e); }
	}
	private final BiConsumer<Object, Object> MAP_ENTRY = this::acceptMapEntry;
	private final Consumer<Object> COL_ENTRY = this::acceptColEntry;

	private void handleMap(final Map<?,?> t) throws IOException {
		final var size = t.size();
		if (size == 0) { safeEmptyArray(); return; }
		if (mapDepth < 64) {
			if (pos >= buffer.length - 1) flushBuffer();
			buffer[pos++] = '{';
			commaNeeded = false;
			mapDepth++;
			try {
				((Map<Object, Object>) t).forEach(MAP_ENTRY);
			} finally {
				mapDepth--;
			}
			if (pos >= buffer.length) flushBuffer();
			buffer[pos++] = '}';
			commaNeeded = true;
			return;
		}
		// Fallback für extreme Tiefe / Cycle-Detection:
		final var flat = takeArray(size * 2);
		mapDumper.target = flat;
		mapDumper.idx    = 0;
		t.forEach(mapDumper);
		mapDumper.target = null;
		if (!push((byte)'{', TYPE_POOLED_MAP, t, flat, size * 2)) returnArray(flat);
	}

	private void handleCollection(final Collection<?> t) throws IOException {
		final var len = t.size();
		if (len == 0) {
			safeEmptyArray();
			return;
		}
		if (mapDepth < 64) {
			if (pos >= buffer.length - 1) flushBuffer();
			buffer[pos++] = '[';
			commaNeeded = false;
			mapDepth++;
			try {
				t.forEach(COL_ENTRY);
			} finally {
				mapDepth--;
			}
			closeArray();
			return;
		}
		push((byte) '[', TYPE_COL, t, null, len);
	}

	private void handleArrayList(final ArrayList<?> t) throws IOException {
		final var len = t.size();
		if (len == 0) {
			safeEmptyArray();
			return;
		}
		if (mapDepth < 64) {
			if (pos >= buffer.length - 1) flushBuffer();
			buffer[pos++] = '[';
			commaNeeded = false;
			mapDepth++;
			try {
				for (var i = 0; i < len; i++) acceptColEntry(t.get(i));
			} finally {
				mapDepth--;
			}
			closeArray();
			return;
		}
		push((byte) '[', TYPE_LIST, t, null, len);
	}

	private void handleValue(final Object val) throws IOException {
		if(handleSimple(val)) return;
		final var h = engine.ofComplex(val.getClass()) instanceof final KeyValueObject[] kv ? kv : DEFAULTOBJ;
		if (h instanceof final KeyValueObject[] parts) push((byte)'{', TYPE_RECORD, val, parts, parts.length);
		else  									       writeEscapedString(val.toString());
	}

	private boolean handleCycle(final Object obj) throws IOException {
		if(stack.depth <8) return false;
		for (var i = 0; i <= stack.depth; i++) {
			if (stack.stack[i].obj == obj) {
				final var replacement = cycleMarker.get();
				if (replacement == null) safeNull();
				else if (replacement instanceof final String s) writeEscapedString(s);
				else writeObject(replacement);
				return true;
			}
		}
		return false;
	}

	private boolean handleSimple(final Object val) throws IOException {
		if (pos + 32 > buffer.length) flushBuffer();
		switch(val) {
		case null                       -> safeNull();
		case final String             t -> writeEscapedString(t);
		case final Long               t -> writeNumber((char)0, t);
		case final Double             t -> writeDouble((char)0, t);
		case final CompactList t when t.singleType() == PRIMITIVE.T_LONG   -> { final var len = t.size(); if (len > 0) { final var p = t.prims(); writeNumber('[',                         p[0] ); for (var i = 1; i < len; i++) writeNumber(',',                         p[i] ); closeArray(); } else safeEmptyArray(); }
		case final CompactList t when t.singleType() == PRIMITIVE.T_DOUBLE -> { final var len = t.size(); if (len > 0) { final var p = t.prims(); writeDouble('[', Double.longBitsToDouble(p[0])); for (var i = 1; i < len; i++) writeDouble(',', Double.longBitsToDouble(p[i])); closeArray(); } else safeEmptyArray(); }
		case final CompactList        t -> push((byte)'[', TYPE_OBJ_ARRAY  , t, null, t.size()); // Iterator is slower
		case final ArrayList<?>       t -> handleArrayList(t);
		case final CompactMap         t -> push((byte)'{', TYPE_COMPACT_MAP, t, null, t.size());
		case final LinkedHashMap<?,?> t -> handleMap(t);
		case final String[]           t -> { if(t.length>0) { write((byte)'['); writeEscapedString(t[0]); for(var i=1; i<t.length; i++) { write((byte)','); writeEscapedString(t[i]); } closeArray(); } else safeEmptyArray(); }
		case final Object[]           t -> push((byte)'[', TYPE_OBJ_ARRAY  , t, null, t.length);
		case final Record             t -> { final var parts = engine.ofComplex(t.getClass()); push((byte)'{', TYPE_RECORD, t, parts, parts.length); }
		case final List<?>            t when t instanceof java.util.RandomAccess -> push((byte)'[', TYPE_LIST, t, null, t.size());	// AttributeList, CopyOnWriteArrayList, RoleList, RoleUnresolvedList, Stack, Vector
		case final Collection<?>      t -> handleCollection(t);
		case final Map<?,?>           t -> handleMap(t);
		case final Integer            t -> writeNumber((char)0, t);
		case final Boolean            t -> safeBoolean(t);
		case final Short              t -> writeNumber((char)0, t.longValue());
		case final Float              t -> writeDouble((char)0, t.doubleValue());
		case final BigInteger         t -> writeBaseAscii(t.toString());
		case final Number             t -> writeFractionalLimited(t.toString());
		case final Enum<?>            t -> writeEnum(t);
		case final Date               t -> timeFormat.writeDate(this, t);
		case final Temporal           t -> timeFormat.writeTemp(this, t);
		case final double []          t -> { if(t.length>0) { writeDouble('[', t[0]); for(var i=1; i<t.length; i++) { writeDouble(',',t[i]); } closeArray(); } else safeEmptyArray(); }
		case final long   []          t -> { if(t.length>0) { writeNumber('[', t[0]); for(var i=1; i<t.length; i++) { writeNumber(',',t[i]); } closeArray(); } else safeEmptyArray(); }
		case final int    []          t -> { if(t.length>0) { writeNumber('[', t[0]); for(var i=1; i<t.length; i++) { writeNumber(',',t[i]); } closeArray(); } else safeEmptyArray(); }
		case final short  []          t -> { if(t.length>0) { writeNumber('[', t[0]); for(var i=1; i<t.length; i++) { writeNumber(',',t[i]); } closeArray(); } else safeEmptyArray(); }
		case final float  []          t -> { if(t.length>0) { writeDouble('[', t[0]); for(var i=1; i<t.length; i++) { writeDouble(',',t[i]); } closeArray(); } else safeEmptyArray(); }
		case final boolean[]          t -> { if(t.length>0) { write((byte)'['); safeBoolean(t[0]); for(var i=1; i<t.length; i++) { write((byte)','); writeBoolean(t[i]); } closeArray(); } else safeEmptyArray(); }
		default                         -> { if(val.getClass().isArray()) { push((byte)'[', TYPE_ARRAY, val, null, Array.getLength(val)); return true; } return false; } }
		return true;
	}

	@Override public void close() throws IOException {
		stack.clear();
		try { flushBuffer(); }
		finally {
			this.out = null;
			STREAM_POOL.release(this);
		}
	}

	private Object transform(final Object val) {
		if (val == null || !hasCoreTransformer) return val;
		final Class<?> c = val.getClass();
		if (c == String.class || c == Integer.class || c == Long.class || c == Boolean.class || c == Double.class) return val;
		final var f = engine.transformer(c);
		return f != null ? f.apply(val) : val;
	}

	private final Function<Object,Object> TRANS = (Function<Object,Object>)this::transform;
	private final Function<Object,Object> PLAIN = (Function<Object,Object>)t->t;

	public void writeObject( final Object root) throws IOException {
		final var baseDepth   = stack.depth;
		final var transform   = hasCoreTransformer ? TRANS : PLAIN;
		final var transformed = transform.apply(root);
		try {
			handleValue(transformed);
			while (stack.depth > baseDepth) {
				final var c = stack.stack[stack.depth];
				final var type = c.type;
				var nextVal = EXHAUSTED;
				switch (type) {
				case TYPE_RECORD      -> {
					final var comps = (KeyValueObject[]) c.meta;
					while (c.idx < c.len) {
						final var comp = comps[c.idx++];
						switch (comp.type()) {
						case 1 -> {
							final var v = comp.intGetter().applyAsInt(c.obj);
							// if(v != 0 || !skip0)
							{ write(comp.jsonKeyBytes(commaNeeded)); writeNumber((char)0, v); }
						}
						case 2 -> {
							final var v = comp.longGetter  ().applyAsLong  (c.obj);
							// if(v != 0 || !skip0)
							{ write(comp.jsonKeyBytes(commaNeeded)); writeNumber((char)0, v); }
						}
						case 3 -> { write(comp.jsonKeyBytes(commaNeeded)); writeDouble((char)0, comp.doubleGetter().applyAsDouble(c.obj)); }
						case 4 -> {
							final var bVal = comp.boolGetter().test(c.obj);
							if (skipFalse && !bVal) continue;
							write(comp.jsonKeyBytes(commaNeeded)); writeBoolean(bVal);
						}
						default -> {
							final var val = transform.apply(comp.objGetter().apply(c.obj));
							if (!isSkipped(val)) {
								write(comp.jsonKeyBytes(commaNeeded));
								nextVal = val;
							}
						}
						}
						if (nextVal != EXHAUSTED) break;
					}
				}
				case TYPE_POOLED_MAP  -> {
					final var array = (Object[]) c.meta;
					final var length = c.len;
					var index = c.idx;
					while (index < length) {
						final var key =           array[index++];
						final var val = transform.apply(array[index++]);
						if (isSkipped(val)) continue;
						writeMapKey(key, EXTSTRING);
						if (!writePrimitiveInline((char)0, val)) { nextVal = val; c.idx = index; break; }
					}
				}
				case TYPE_COMPACT_MAP -> {
					final var cMap  = (CompactMap) c.obj;
					final var data  = cMap.getRawData();
					final var prims = cMap.prims();
					final var sType = cMap.singleType();
					while (c.idx < c.len) {
						final var entryIdx = c.idx++;
						final var key      = data[entryIdx << 1];
						if (key == null) continue;
						if (sType == PRIMITIVE.T_BOOLEAN) {
							final var v = prims[entryIdx];
							if (v != 0 || !skipFalse) { writeMapKey(key, INTERNING); writeBoolean(v!=0); }
							continue;
						}
						if (sType == PRIMITIVE.T_LONG) {
							final var v = prims[entryIdx];
							if (v != 0 || !skip0) { writeMapKey(key, INTERNING); writeNumber((char)0, v); }
							continue;
						}
						if (sType == PRIMITIVE.T_DOUBLE) {
							writeMapKey(key, INTERNING);
							writeDouble((char)0, Double.longBitsToDouble(prims[entryIdx]));
							continue;
						}
						final var val = data[(entryIdx << 1) + 1];
						if (val == PRIMITIVE.BOOLEAN) {
							final var v = prims[entryIdx];
							if (v != 0 || !skipFalse) { writeMapKey(key, INTERNING); writeBoolean((char)0, 0!=v); }
							continue;
						}
						if (val == PRIMITIVE.LONG) {
							final var v = prims[entryIdx];
							if (v != 0 || !skip0) { writeMapKey(key, INTERNING); writeNumber((char)0, v); }
							continue;
						}
						if (val == PRIMITIVE.DOUBLE) {
							writeMapKey(key, INTERNING);
							writeDouble((char)0, Double.longBitsToDouble(prims[entryIdx]));
							continue;
						}
						final var tVal = transform.apply(val);
						if (isSkipped(tVal)) continue;
						writeMapKey(key, INTERNING);
						if (!writePrimitiveInline((char)0, tVal)) { nextVal = tVal; break; }
					}
				}
				case TYPE_OBJ_ARRAY   -> {
					if (c.obj instanceof final CompactList cList) {
						final var data  = cList.getRawData();
						final var prims = cList.prims();
						final var sType = cList.singleType();
						listLoop: while (c.idx < c.len) {
							final var i = c.idx++;

							if (sType == PRIMITIVE.T_BOOLEAN) { writeBoolean(commaNeeded ? ',' : 0,                    0 != prims[i] ); continue listLoop; }
							if (sType == PRIMITIVE.T_LONG   ) { writeNumber (commaNeeded ? ',' : 0,                         prims[i] ); continue listLoop; }
							if (sType == PRIMITIVE.T_DOUBLE ) { writeDouble (commaNeeded ? ',' : 0, Double.longBitsToDouble(prims[i])); continue listLoop; }
							var val = data[i];
							if (val   == PRIMITIVE.BOOLEAN ) { writeBoolean (commaNeeded ? ',' : 0,                     0!= prims[i] ); continue listLoop; }
							if (val   == PRIMITIVE.LONG    ) { writeNumber  (commaNeeded ? ',' : 0,                         prims[i] ); continue listLoop; }
							if (val   == PRIMITIVE.DOUBLE  ) { writeDouble  (commaNeeded ? ',' : 0, Double.longBitsToDouble(prims[i])); continue listLoop; }
							val = transform.apply(val);
							if (isSkipped(val)) continue listLoop;
							if (!writePrimitiveInline(commaNeeded ? ',' : 0, val)) { nextVal = val; break listLoop; }
						}
					} else {
						final var array = (Object[]) c.obj;
						while (c.idx < c.len) {
							final var val = transform.apply(array[c.idx++]);
							if (!isSkipped(val) && !writePrimitiveInline(commaNeeded ? ',' : 0, val)) { nextVal = val; break; }
						}
					}
				}
				case TYPE_LIST        -> {
					@SuppressWarnings("unchecked")
					final var list = (java.util.List<Object>) c.obj;
					while (c.idx < c.len) {
						final var val = transform.apply(list.get(c.idx++));
						if (!isSkipped(val) && !writePrimitiveInline(commaNeeded ? ',' : 0, val)) { nextVal = val; break; }
					}
				}
				case TYPE_COL         -> {
					final Iterator<?> it = (Iterator<?>) c.meta;
					while (it.hasNext()) {
						c.idx++;
						final Object val = it.next();
						if (!isSkipped(val) && !writePrimitiveInline(commaNeeded ? ',' : 0, val)) { nextVal = val; break; }
					}
				}
				case TYPE_ARRAY       -> {
					while (c.idx < c.len) {
						final var val = transform.apply(Array.get(c.obj, c.idx++));
						if (!isSkipped(val) && !writePrimitiveInline(commaNeeded ? ',' : 0, val)) { nextVal = val; break; }
					}
				}
				default               -> { }
				}
				if (nextVal == EXHAUSTED) {
					write(isContainerType(type) ? (byte)']' : (byte)'}');
					commaNeeded = true;
					if (type == TYPE_POOLED_MAP) returnArray((Object[]) c.meta);
					c.clear();
					stack.depth--;
				} else handleValue(nextVal);
			}
		} catch (final Exception t) { throw MyRuntimeException.of(t); }
	}

	private static class MyRuntimeException extends RuntimeException {
		private static final long serialVersionUID = 1L;
		private StackTraceElement[] ste;
		MyRuntimeException(final Throwable t) { super(t.getMessage(), null, false, false); this.ste = t.getStackTrace(); }
		static MyRuntimeException of(final Throwable t) throws IOException {
			if(t instanceof final RuntimeException e) throw e;
			if(t instanceof final IOException e) throw e;
			return new MyRuntimeException(t);
		}
		@Override public synchronized Throwable fillInStackTrace() { return this; }
		@Override public StackTraceElement[] getStackTrace() { return ste; }
		@Override public void setStackTrace(final StackTraceElement[] v) { this.ste = v; }
	}

}