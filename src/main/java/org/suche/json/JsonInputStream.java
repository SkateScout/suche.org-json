package org.suche.json;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.time.temporal.Temporal;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class JsonInputStream extends BufferedStream implements AutoCloseable, MetaPool {
	private static final ObjectPool<JsonInputStream> STREAM_POOL = new ObjectPool<>(64, JsonInputStream::new);

	private final CtxStack engineStack = new CtxStack();
	private int lastArraySize = 16;
	ObjectMeta[] metaCache;

	static final class CTX {
		long typeDesc;
		Object obj;
		Object meta;
		int targetIdx;
		void set(final long pTypeDesc, final Object pObj, final Object pMeta, final int pTargetIdx) { this.typeDesc = pTypeDesc; this.obj = pObj; this.meta = pMeta; this.targetIdx = pTargetIdx; }
		public void clean() { this.obj = null; this.meta = null; }
	}

	final class CtxStack {
		private final CTX[] stack64 = new CTX[64];
		CTX[] stack = stack64;
		int depth = -1;
		CtxStack() { for (var i = 0; i < 64; i++) stack[i] = new CTX(); }
		void push(final long typeDesc, final Object obj, final Object meta, final int targetIdx, final int limit) {
			if (++depth >= stack.length) {
				if(depth > limit) throwInvalid("StackOverflowError");
				final var oldLen = stack.length;
				stack = Arrays.copyOf(stack, oldLen * 2);
				for (var i = oldLen; i < stack.length; i++) stack[i] = new CTX();
			}
			stack[depth].set(typeDesc, obj, meta, targetIdx);
		}
		void clear() {
			for (var i = 0; i <= depth; i++) stack[i].clean();
			depth = -1;
		}
	}

	private JsonInputStream() {}

	@Override public int depth() { return engineStack.depth; }

	static JsonInputStream of(final InputStream in, final InternalEngine engine) {
		final var s = STREAM_POOL.acquire();
		s.init(in, engine);
		s.limit = 0;
		s.pos = 0;
		s.engineStack.depth = -1;
		s.lastArraySize = 16;
		s.metaCache = engine.metaCache();
		return s;
	}

	static JsonInputStream of(final byte[] bs, final InternalEngine engine) {
		final var s = STREAM_POOL.acquire();
		final var l = Math.min(bs.length, s.buffer.length);
		final var in = bs.length <= s.buffer.length ? null : new ByteArrayInputStream(bs);
		s.init(in, engine);
		if(in == null) {
			s.limit = l;
			s.pos = 0;
			System.arraycopy(bs, 0, s.buffer, 0, l);
		}
		s.engineStack.depth = -1;
		s.lastArraySize = 16;
		s.metaCache = engine.metaCache();
		return s;
	}

	@Override
	public void close() throws IOException {
		engineStack.clear();
		depth = -1;
		if (internPool != null) internPool.clear();
		Arrays.fill(onceInternal, 0, onceInternalSize, null);
		onceInternalSize = 0;
		final var oldIn = this.in;
		this.in = null;
		STREAM_POOL.release(this);
		if (oldIn != null) oldIn.close();
	}

	private void fillNullValue(final long typeDesc, final Object obj, final int targetIdx, final ObjectMeta meta) throws IOException {
		parseNull();
		if (engine.config().skipDefaultNulls() && typeDesc >= 0L) return;
		if ((typeDesc & 1L) != 0L) {
			final var primId = (int) (typeDesc >> 1);
			switch (primId) {
			case ObjectMeta.PRIM_BOOLEAN                       -> meta.set(this, obj, targetIdx, Boolean.FALSE);
			case ObjectMeta.PRIM_DOUBLE, ObjectMeta.PRIM_FLOAT -> meta.setDouble(this, obj, targetIdx, 0.0);
			case ObjectMeta.PRIM_INT, ObjectMeta.PRIM_LONG     -> meta.setLong(this, obj, targetIdx, 0L);
			default -> meta.set(this, obj, targetIdx, null);
			}
		} else {
			meta.set(this, obj, targetIdx, null);
		}
	}

	private boolean consumeCommaIfPresent() throws IOException {
		if (pos < limit && buffer[pos] == ',') { pos++; return true; }
		return consumeCommaSlow();
	}

	private void parseQuotedIntLong(final ObjectMeta meta, final Object context, final int targetIdx) throws IOException {
		pos++;
		final var val = parseLongPrimitive();
		if (pos >= limit || buffer[pos++] != '"') throwTypeMismatch(meta, context, targetIdx, "Expected closing quote after numeric value");
		meta.setLong(this, context, targetIdx, val);
	}

	private void parseQuotedDoubleFloat(final ObjectMeta meta, final Object context, final int targetIdx) throws IOException {
		pos++;
		final var val = parseDoublePrimitive();
		if (pos >= limit || buffer[pos++] != '"') throwTypeMismatch(meta, context, targetIdx, "Expected closing quote after float value");
		meta.setDouble(this, context, targetIdx, val);
	}

	private void parseQuotedBoolean(final ObjectMeta meta, final Object context, final int targetIdx) throws IOException {
		pos++;
		final var val = parseBooleanPrimitive();
		if (pos >= limit || buffer[pos++] != '"') throwTypeMismatch(meta, context, targetIdx, "Expected closing quote after float value");
		meta.set(this, context, targetIdx, val);
	}

	private boolean consumeCommaSlow() throws IOException {
		var p = pos;
		final var l = limit;
		final var buf = buffer;
		while (p < l) {
			final var c = buf[p];
			if (c == ',') { pos = p + 1; return true; }
			if ((c & 0xC0) != 0 || (1L << c & WHITESPACE_MASK) == 0) { pos = p; return false; }
			p++;
		}
		pos = p;
		skipWhitespace();
		if (pos < limit && buffer[pos] == ',') { pos++; return true; }
		return false;
	}

	private Object parsePrimitiveArray(final long typeDesc) throws IOException {
		final var primId = (int)(typeDesc>>1);
		final var size = lastArraySize > 0 && lastArraySize < 1024 ? lastArraySize : 16;
		return switch (primId) {
		case ObjectMeta.PRIM_DOUBLE  -> parseDoubleArray (new double [size]);
		case ObjectMeta.PRIM_LONG    -> parseLongArray   (new long   [size]);
		case ObjectMeta.PRIM_INT     -> parseIntArray    (new int    [size]);
		case ObjectMeta.PRIM_BOOLEAN -> parseBooleanArray(new boolean[size]);
		case ObjectMeta.PRIM_BYTE    -> parseByteArray   (new byte   [size]);
		case ObjectMeta.PRIM_SHORT   -> parseShortArray  (new short  [size]);
		case ObjectMeta.PRIM_FLOAT   -> parseFloatArray  (new float  [size]);
		case ObjectMeta.PRIM_CHAR    -> parseCharArray   (new char   [size]);
		case ObjectMeta.PRIM_STRING  -> parseStringArray (new String [size]);
		default -> null;
		};
	}

	private byte[] parseByteArray(byte[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = (byte) parseLongPrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private short  [] parseShortArray(short[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = (short) parseLongPrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private float  [] parseFloatArray(float[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = (float) parseDoublePrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private char   [] parseCharArray(char[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			if (buffer[pos] == '"') {
				final var s = parseStringValue();
				b[idx] = s.isEmpty() ? '\0' : s.charAt(0);
			} else {
				b[idx] = (char) parseLongPrimitive();
			}
			idx++;
			consumeCommaIfPresent();
		}
	}

	private double [] parseDoubleArray(double[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = parseDoublePrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private int    [] parseIntArray(int[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = (int) parseLongPrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private long   [] parseLongArray(long[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = parseLongPrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	private boolean[] parseBooleanArray(boolean[] b) throws IOException {
		var idx = 0;
		while (true) {
			skipWhitespace();
			if (pos < limit && buffer[pos] == ']') { pos++; lastArraySize = idx; return Arrays.copyOf(b, idx); }
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			b[idx] = parseBooleanPrimitive();
			idx++;
			consumeCommaIfPresent();
		}
	}

	@SuppressWarnings("unchecked")
	private Object parseRawTemporal(final Class<?> targetType) throws IOException {
		if (limit - pos < 40) ensure(40);
		pos++; // '"' überspringen
		final var start = pos;
		final var buf = buffer;
		while (pos < limit) {
			final var b = buf[pos];
			if (b == '"') break;
			if (b == '\\') throwInvalid("Escapes not supported in dates");
			pos++;
		}
		if (pos >= limit) throwInvalid("Unexpected end of date string");
		final var end = pos++; // Schließendes '"' überspringen
		if (end == start) return null;
		final var tc = (Class<? extends Temporal>) targetType;
		return FastDateTime.parseFast(tc, buf, start, end);
	}

	private String [] parseStringArray(String[] b) throws IOException {
		var idx = 0;
		var expectValue = false;
		while (true) {
			skipWhitespace();
			if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpected end in String array"); }
			final var c = buffer[pos];
			if (c == ']') {
				if (expectValue) throwInvalid("Trailing comma in String array");
				pos++;
				lastArraySize = idx;
				return Arrays.copyOf(b, idx);
			}
			if (idx > 0 && !expectValue) throwInvalid("Expected comma in String array");
			if (idx == b.length) b = Arrays.copyOf(b, b.length << 1);
			if (c == 'n') {
				parseNull();
				b[idx] = null;
			} else {
				b[idx] = parseStringValue();
			}
			idx++;
			expectValue = consumeCommaIfPresent();
		}
	}

	// ############################### Non Recursive state engine ##############################

	private Object runStateEngine(final long startTypeDesc, final Object startObj, final Object startMeta, final int startIdx) throws Throwable {
		final var stackLimit = engine.config().maxDepth();
		var curTypeDesc = startTypeDesc;
		var context = startObj;
		var meta    = (ObjectMeta) startMeta;
		var idx     = startIdx;
		engineStack.clear();
		var needsComma = false;
		var trailingComma = false;
		while (true) {
			if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpected end.5"); }
			final var b = buffer[pos];
			switch (b) {
			case '\t', '\n', '\r', ' ' -> { pos++; skipWhitespace(); }
			case '"' -> {
				if (needsComma) throwTypeMismatch(meta, context, idx , "Expected comma bevore STRING");
				if (curTypeDesc >= 0L && idx < 0) {
					idx = parseStringKeyAsIndex(context, meta);
					needsComma = false;
					trailingComma = false;
				} else {
					final var targetTD = idx >= 0 ? meta.fieldDescriptor(idx) : 0L;
					switch ((int) targetTD) {
					case ObjectMeta.SW_BYTE_ARRAY                            -> meta.set(this, context, idx, parse64());
					case ObjectMeta.SW_RAW_DATE                              -> meta.set(this, context, idx, parseRawTemporal(curTypeDesc < 0L ? meta.type(0) : meta.typeOf(idx)));
					case ObjectMeta.SW_PRIM_INT   , ObjectMeta.SW_PRIM_LONG  -> parseQuotedIntLong    (meta, context, idx);
					case ObjectMeta.SW_PRIM_DOUBLE, ObjectMeta.SW_PRIM_FLOAT -> parseQuotedDoubleFloat(meta, context, idx);
					case ObjectMeta.SW_PRIM_BOOLEAN                          -> parseQuotedBoolean    (meta, context, idx);
					case ObjectMeta.SW_PRIM_STRING , ObjectMeta.IDX_GENERIC  -> meta.set(this, context, idx, parseStringValue());
					default -> { final var str = parseStringValue(); meta.set(this, context, idx, str.length() == 0 ? null : str); }
					}
					idx = curTypeDesc < 0L ? idx + 1 : -1;
					final var hasComma = consumeCommaIfPresent();
					needsComma = !hasComma;
					trailingComma = hasComma;
				}
			}
			case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' -> {
				if (needsComma) throwInvalid("Expected comma before NUMBER");
				if (curTypeDesc >= 0L && idx < 0) throwInvalid( "Expected key before NUMBER");
				parseNumericPrimitive(meta, context, idx, curTypeDesc);
				idx = curTypeDesc < 0L ? idx + 1 : -1;
				final var hasComma = consumeCommaIfPresent();
				needsComma = !hasComma;
				trailingComma = hasComma;
			}
			case 'n' -> {
				if (needsComma) throwTypeMismatch(meta, context, idx , "Expected comma before NULL");
				if (curTypeDesc >= 0L && idx < 0) throwTypeMismatch(meta, context, idx , "Expected key before NULL");
				fillNullValue(curTypeDesc, context, idx, meta);
				idx = curTypeDesc < 0L ? idx + 1 : -1;
				final var hasComma = consumeCommaIfPresent();
				needsComma = !hasComma;
				trailingComma = hasComma;
			}
			case 't', 'f' -> {
				if (needsComma) throwTypeMismatch(meta, context, idx , "Expected comma before BOOLEAN");
				if (curTypeDesc >= 0L && idx < 0) throwTypeMismatch(meta, context, idx , "Expected key before BOOLEAN");
				meta.setBoolean(this, context, idx, parseTrueOrFalse(b == 't'));
				idx = curTypeDesc < 0L ? idx + 1 : -1;
				final var hasComma = consumeCommaIfPresent();
				needsComma = !hasComma;
				trailingComma = hasComma;
			}
			case '{' -> {
				if (needsComma                  ) throwTypeMismatch(meta, context, idx , "Expected comma before OBJECT");
				if (curTypeDesc >= 0L && idx < 0) throwTypeMismatch(meta, context, idx , "Expected key before OBJECT");
				final var nextDesc = meta.fieldDescriptor(idx);
				if (nextDesc < 0L || (nextDesc & 1L) != 0L) {
					pos++;
					skipWhitespace();
					if (pos < limit && buffer[pos] == '}') {
						pos++;
						meta.set(this, context, idx, null);
						idx = curTypeDesc < 0L ? idx + 1 : -1;
						final var hasComma = consumeCommaIfPresent();
						needsComma = !hasComma;
						trailingComma = hasComma;
					} else {
						throwTypeMismatch(meta, context, idx , "Expected got unexpected '{'");
					}
				} else {
					engineStack.push(curTypeDesc, context, meta, idx, stackLimit);
					curTypeDesc = nextDesc;
					pos++;
					meta = metaCache[(int) (curTypeDesc >> 1)];
					context = meta.start(this);
					idx = -1;
					needsComma = false;
					trailingComma = false;
				}
			}
			case '}', ']' -> {
				if (trailingComma) throwInvalid("Trailing comma");
				if (b == '}') {
					if (curTypeDesc    <  0L) throwTypeMismatch(meta, context, idx , "Expected ']', got '}'");
					if (idx            >= 0 ) throwTypeMismatch(meta, context, idx , "Expected value, got '}'");
				} else if (curTypeDesc >= 0L) throwTypeMismatch(meta, context, idx , "Expected '}', got ']'");

				pos++;
				final var finishedObj = meta.end(this, context);
				if (engineStack.depth < 0) return finishedObj;
				final var parent = engineStack.stack[engineStack.depth--];
				curTypeDesc = parent.typeDesc;
				context      = parent.obj;
				meta     = (ObjectMeta) parent.meta;
				idx      = parent.targetIdx;
				meta.set(this, context, idx, finishedObj);
				idx      = curTypeDesc < 0L ? idx + 1 : -1;
				final var hasComma = consumeCommaIfPresent();
				needsComma = !hasComma;
				trailingComma = hasComma;
			}
			case '[' -> {
				if (needsComma) throwInvalid("Expected comma");
				if (curTypeDesc >= 0L && idx < 0) throwInvalid("Expected key");
				pos++;
				var childDesc = meta.fieldDescriptor(idx);
				if (childDesc >= 0L) {
					if ((int) (childDesc >> 1)!= ObjectMeta.IDX_MAP) throwTypeMismatch(meta, context, idx , OBJECT_INSTEAD_OF_ARRAY);
					childDesc = ObjectMeta.DESC_COLLECTION;
				}
				if ((childDesc & 1L) != 0L && childDesc < 0L) {
					meta.set(this, context, idx, parsePrimitiveArray(childDesc));
					idx = curTypeDesc < 0L ? idx + 1 : -1;
					final var hasComma = consumeCommaIfPresent();
					needsComma = !hasComma;
					trailingComma = hasComma;
				} else {
					engineStack.push(curTypeDesc, context, meta, idx, stackLimit);
					curTypeDesc   = childDesc;
					meta       = metaCache[(int) (curTypeDesc >> 1)];
					context        = meta.start(this);
					idx        = 0;
					needsComma    = false;
					trailingComma = false;
				}
			}
			default -> throwInvalid("Unexpected CHAR.1");
			}
		}
	}
	// ############################### Public Part #############################################

	public <T> T readObject(final Class<T> targetType) throws Throwable { return readObject((Type)targetType); }

	@SuppressWarnings("unchecked")
	public <T> T readObject(final Type targetType) throws Throwable {
		skipWhitespace();
		if (pos >= limit) {
			// if(offset()==0) return null; FIXME via option
			throwInvalid("Empty JSON document");
		}

		final var b = buffer[pos];
		var targetMeta = engine.metaOf(targetType);

		if (b == '[' && targetMeta != null && (targetMeta.cacheIndex == ObjectMeta.IDX_MAP || targetMeta.cacheIndex == ObjectMeta.IDX_GENERIC)) {
			targetMeta = metaCache[ObjectMeta.IDX_COLLECTION];
		}
		final var isArray = b == '[';
		final var startTypeDesc = EngineImpl.createTypeDesc(isArray, false, targetMeta != null ? targetMeta.cacheIndex : 0);

		final T result;

		// By-pass the state engine entirely for root-level primitive values
		if (b != '{' && b != '[') result = (T) parsePrimitiveInline(b, startTypeDesc);
		else if (this.maxRecursiveDepth <= 0) {
			pos++;
			result = (T) runStateEngine(startTypeDesc, targetMeta != null ? targetMeta.start(this) : null, targetMeta, isArray ? 0 : -1);
		} else if (b == '{') {
			pos++;
			result = (T) parseRecordRecursive(targetMeta != null ? targetMeta : metaCache[ObjectMeta.IDX_MAP], 0);
		} else { // b == '['
			pos++;
			result = (T) parseArrayRecursive(targetMeta != null ? targetMeta : metaCache[ObjectMeta.IDX_COLLECTION], 0);
		}

		if (!engine.ignoreTrailing()) checkTrailing();
		return result;
	}

	private  void checkTrailing() throws IOException {
		skipWhitespace();
		if (pos < limit) throwInvalid("Trailing garbage after JSON document");
	}

	private Object parsePrimitiveInline(final byte b, final long typeDesc) throws IOException {
		return switch (b) {
		case '"' -> parseStringValue();
		case 't' -> parseTrue();
		case 'f' -> parseFalse();
		case 'n' -> parseNull();
		default  -> parseNumber(typeDesc);
		};
	}

	@SuppressWarnings("unchecked")
	public <T> T[] readRecords(final Class<T> targetClass) throws IOException {
		skipWhitespace();
		expect((byte) '[');
		final var metaIdx = ((EngineImpl) engine).getDynamicMetaId(targetClass, targetClass, ObjectMeta.TYPE_OBJ_ARRAY);
		final var meta = metaCache[metaIdx];
		final var typeDesc = EngineImpl.createTypeDesc(true, false, metaIdx);
		try {
			final var ret = (T[]) (this.maxRecursiveDepth <= 0 ?
					runStateEngine(typeDesc, meta.start(this), meta, 0)
					: parseArrayRecursive(meta, 0));
			if(!engine.ignoreTrailing()) checkTrailing();
			return ret;
		} catch(final IOException | RuntimeException e) { throw e;
		} catch(final Throwable e) { throw new RuntimeException(e); }
	}

	@SuppressWarnings("unchecked")
	public <V> Map<String, V> readMap(final Class<V> valueClass) throws IOException {
		skipWhitespace();
		expect((byte) '{');
		final var metaIdx = ((EngineImpl) engine).getDynamicMetaId(valueClass, valueClass, ObjectMeta.TYPE_MAP);
		final var meta = metaCache[metaIdx];
		final var typeDesc = EngineImpl.createTypeDesc(false, false, metaIdx);
		try {
			final var ret = (Map<String, V>) (this.maxRecursiveDepth <= 0 ?
					runStateEngine(typeDesc, meta.start(this), meta, -1)
					: parseRecordRecursive(meta, 0));
			if(!engine.ignoreTrailing()) checkTrailing();
			return ret;
		} catch(final IOException | RuntimeException e) { throw e;
		} catch(final Throwable e) { throw new RuntimeException(e); }
	}

	@SuppressWarnings("unchecked")
	public <T> Collection<T> readCollection(final Class<T> elementClass) throws IOException {
		skipWhitespace();
		expect((byte) '[');
		final var metaIdx = ((EngineImpl) engine).getDynamicMetaId(elementClass, elementClass, ObjectMeta.TYPE_COLLECTION);
		final var meta = metaCache[metaIdx];
		final var typeDesc = EngineImpl.createTypeDesc(true, false, metaIdx);
		try {
			final var ret = (List<T>) (this.maxRecursiveDepth <= 0 ?
					runStateEngine(typeDesc, meta.start(this), meta, 0)
					: parseArrayRecursive(meta, 0));
			if(!engine.ignoreTrailing()) checkTrailing();
			return ret;
		} catch(final IOException | RuntimeException e) { throw e;
		} catch(final Throwable e) { throw new RuntimeException(e); }
	}

	@SuppressWarnings("unchecked")
	@Deprecated(forRemoval = true, since = "use readCollection")
	public <T> List<T> readList(final Class<T> elementClass) throws IOException { return (List<T>)readCollection(elementClass); }
	@SuppressWarnings("unchecked")
	@Deprecated(forRemoval = true, since = "use readCollection")
	public <T> Set<T>   readSet(final Class<T> elementClass) throws IOException { return (Set <T>)readCollection(elementClass); }

	// ========================================================================
	// RECURSIVE FAST-PATH ENGINE (Mit Hybrid-Fallback zur State-Machine)
	// ========================================================================
	private static final String OBJECT_INSTEAD_OF_ARRAY = "Expected object, got '['";

	private Object parseRecordRecursive(final ObjectMeta meta, final int recursionDeep) throws Throwable {
		final var context = meta.start(this);
		final var limitDepth = this.maxDepth;
		// Pre-resolve loop-invariant descriptors for Maps to eliminate rel32 CALL overhead in the hot loop
		final var isMap   = meta.metaType == ObjectMeta.TYPE_MAP;
		final var mapDesc = isMap ? meta.getComponentDescriptor() : 0L;
		var expectKey = false;
		while (true) {
			if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpedted END.2"); }
			var b = buffer[pos];
			if ((b & 0xC0) == 0 && (1L << b & WHITESPACE_MASK) != 0) skipWhitespace();
			if (pos < limit && buffer[pos] == (byte) '}') {
				if (expectKey) throwInvalid("Trailing comma in object");
				pos++;
				return meta.end(this, context);
			}
			if (buffer[pos] != '"') throwInvalid("Expected '\"' for object key");
			final var targetIdx = parseStringKeyAsIndex(context, meta);

			if (targetIdx < 0) { skipWhitespace(); skipValue(); expectKey = consumeCommaIfPresent(); continue; }
			// Use register-based conditional move for Maps instead of executing a rel32 CALL per entry
			final var targetTD  = isMap ? mapDesc : meta.fieldDescriptor(targetIdx);
			if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpedted END.1"); }
			b = buffer[pos];
			if ((b & 0xC0) == 0 && (1L << b & WHITESPACE_MASK) != 0) { skipWhitespace(); b = buffer[pos]; }
			switch (b) {
			case '-','0','1','2','3','4','5','6','7','8','9' -> parseNumericPrimitive(meta, context, targetIdx, targetTD);
			case 'n' -> fillNullValue(targetTD, context, targetIdx, meta);
			case 't' -> meta.setBoolean(this, context, targetIdx, parseTrue());
			case 'f' -> meta.setBoolean(this, context, targetIdx, parseFalse());
			case '"' -> {
				switch ((int)targetTD) {
				case ObjectMeta.SW_BYTE_ARRAY                            -> meta.set(this, context, targetIdx, parse64());
				case ObjectMeta.SW_RAW_DATE                              -> meta.set(this, context, targetIdx, parseRawTemporal(meta.typeOf(targetIdx)));
				case ObjectMeta.SW_PRIM_INT   , ObjectMeta.SW_PRIM_LONG  -> parseQuotedIntLong(meta, context, targetIdx);
				case ObjectMeta.SW_PRIM_DOUBLE, ObjectMeta.SW_PRIM_FLOAT -> parseQuotedDoubleFloat(meta, context, targetIdx);
				case ObjectMeta.SW_PRIM_BOOLEAN                          -> parseQuotedBoolean(meta, context, targetIdx);
				case ObjectMeta.SW_PRIM_STRING , ObjectMeta.IDX_GENERIC  -> meta.set(this, context, targetIdx, parseStringValue());
				default -> { final var str = parseStringValue(); meta.set(this, context, targetIdx, str.length() == 0 ? null : str); }
				}
			}
			case '{' -> {
				final var fieldDesc = targetTD;
				if (fieldDesc < 0L || (fieldDesc & 1L) != 0L) {
					pos++;
					skipWhitespace();
					if (pos < limit && buffer[pos] == '}') {
						pos++;
						meta.set(this, context, targetIdx, null);
					} else {
						throwTypeMismatch(meta, context, targetIdx, "Expected primitive or array, got '{'");
					}
				} else {
					final var childMeta = meta.childMeta(targetIdx);
					final var fallbackMeta = childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_MAP];
					if (recursionDeep >= limitDepth) {
						final var passDesc = fieldDesc == 0L ? (long) ObjectMeta.IDX_MAP << 1 : fieldDesc;
						meta.set(this, context, targetIdx, runStateEngine(passDesc, fallbackMeta.start(this), fallbackMeta, -1));
					} else {
						pos++;
						meta.set(this, context, targetIdx, parseRecordRecursive(fallbackMeta, recursionDeep + 1));
					}
				}
			}
			case '[' -> {
				final var childdDesc = targetTD;
				final var metaIdx = (int) (childdDesc >>> 1);
				if (childdDesc >= 0L && metaIdx != ObjectMeta.IDX_GENERIC && metaIdx != ObjectMeta.IDX_MAP) throwTypeMismatch(meta, context, targetIdx, OBJECT_INSTEAD_OF_ARRAY);
				if ((childdDesc & 1L) != 0L && childdDesc < 0L) {
					pos++;
					meta.set(this, context, targetIdx, parsePrimitiveArray(childdDesc));
				} else {
					final var childMeta = meta.childMeta(targetIdx);
					final var isFallbackToCollection = childdDesc >= 0L && (metaIdx == ObjectMeta.IDX_MAP || metaIdx == ObjectMeta.IDX_GENERIC);
					final var fallbackMeta = isFallbackToCollection ? metaCache[ObjectMeta.IDX_COLLECTION] : childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_COLLECTION];
					if (recursionDeep >= limitDepth) {
						final var passDesc = isFallbackToCollection ? ObjectMeta.DESC_COLLECTION : childdDesc == 0L ? ObjectMeta.DESC_COLLECTION : childdDesc;
						meta.set(this, context, targetIdx, runStateEngine(passDesc, fallbackMeta.start(this), fallbackMeta, 0));
					} else {
						pos++;
						meta.set(this, context, targetIdx, parseArrayRecursive(fallbackMeta, recursionDeep + 1));
					}
				}
			}
			default -> throwTypeMismatch(meta, context, targetIdx, "Unexpected CHAR");
			}
			if (pos < limit && buffer[pos] == ',') { pos++; expectKey = true; } else expectKey = consumeCommaSlow();
		}
	}

	private Object parseArrayRecursive(final ObjectMeta meta, final int recursionDeep) throws Throwable {
		final var context    = meta.start(this);
		final var limitDepth = this.maxDepth;
		final var childDesc  = meta.fieldDescriptor(0);
		var idx = 0;
		var expectValue = false;
		var objPassDesc = 0L;
		var arrPassDesc = 0L;
		ObjectMeta objFallbackMeta = null;
		ObjectMeta arrFallbackMeta = null;
		var isPrimitive = false;
		var metaIdx = 0;
		while (true) {
			if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpected end"); }
			var b = buffer[pos];
			if ((b & 0xC0) == 0 && (1L << b & WHITESPACE_MASK) != 0) {
				skipWhitespace();
				if (pos >= limit) { ensure(1); if (pos >= limit) throwInvalid("Unexpected end"); }
				b = buffer[pos];
			}
			if (b == ']') {
				if (expectValue) throwTypeMismatch(meta, context, idx , "Trailing comma in array");
				pos++;
				return meta.end(this, context);
			}
			switch (b) {
			case '-','0','1','2','3','4','5','6','7','8','9' -> parseNumericPrimitive(meta, context, idx, childDesc);
			case 'n' -> fillNullValue(childDesc, context, idx, meta);
			case 't' -> meta.setBoolean(this, context, idx, parseTrue());
			case 'f' -> meta.setBoolean(this, context, idx, parseFalse());
			case '"' -> {
				switch ((int) childDesc) {
				case ObjectMeta.SW_BYTE_ARRAY                            -> meta.set(this, context, idx, parse64());
				case ObjectMeta.SW_RAW_DATE                              -> meta.set(this, context, idx, parseRawTemporal(meta.type(0)));
				case ObjectMeta.SW_PRIM_INT   , ObjectMeta.SW_PRIM_LONG  -> parseQuotedIntLong    (meta, context, idx);
				case ObjectMeta.SW_PRIM_DOUBLE, ObjectMeta.SW_PRIM_FLOAT -> parseQuotedDoubleFloat(meta, context, idx);
				case ObjectMeta.SW_PRIM_BOOLEAN                          -> parseQuotedBoolean    (meta, context, idx);
				case ObjectMeta.SW_PRIM_STRING , ObjectMeta.IDX_GENERIC  -> meta.set(this, context, idx, parseStringValue());
				default -> { final var str = parseStringValue(); meta.set(this, context, idx, str.length() == 0 ? null : str); }
				}
			}
			case '{' -> {
				if (objFallbackMeta == null) {
					isPrimitive = (childDesc & 1L) != 0L;
					metaIdx = (int) (childDesc >>> 1);
					final var childMeta = metaIdx == ObjectMeta.IDX_GENERIC ? null : metaCache[metaIdx];
					objFallbackMeta = childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_MAP];
					objPassDesc = childDesc == 0L ? (long) ObjectMeta.IDX_MAP << 1 : childDesc;
					final var isFallbackToCollection = childDesc >= 0L && (metaIdx == ObjectMeta.IDX_MAP || metaIdx == ObjectMeta.IDX_GENERIC);
					arrFallbackMeta = isFallbackToCollection ? metaCache[ObjectMeta.IDX_COLLECTION] : childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_COLLECTION];
					arrPassDesc = isFallbackToCollection ? ObjectMeta.DESC_COLLECTION : childDesc == 0L ? ObjectMeta.DESC_COLLECTION : childDesc;
				}
				if (childDesc < 0L || isPrimitive) throwTypeMismatch(meta, context, idx , "Expected array, got '{'");
				if (recursionDeep >= limitDepth) {
					meta.set(this, context, idx, runStateEngine(objPassDesc, objFallbackMeta.start(this), objFallbackMeta, -1));
				} else {
					pos++;
					meta.set(this, context, idx, parseRecordRecursive(objFallbackMeta, recursionDeep + 1));
				}
			}
			case '[' -> {
				if (arrFallbackMeta == null) {
					isPrimitive = (childDesc & 1L) != 0L;
					metaIdx = (int) (childDesc >>> 1);
					final var childMeta = metaIdx == ObjectMeta.IDX_GENERIC ? null : metaCache[metaIdx];
					objFallbackMeta = childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_MAP];
					objPassDesc = childDesc == 0L ? (long) ObjectMeta.IDX_MAP << 1 : childDesc;
					final var isFallbackToCollection = childDesc >= 0L && (metaIdx == ObjectMeta.IDX_MAP || metaIdx == ObjectMeta.IDX_GENERIC);
					arrFallbackMeta = isFallbackToCollection ? metaCache[ObjectMeta.IDX_COLLECTION] : childMeta != null ? childMeta : metaCache[ObjectMeta.IDX_COLLECTION];
					arrPassDesc     = isFallbackToCollection ?           ObjectMeta.DESC_COLLECTION : childDesc == 0L ? ObjectMeta.DESC_COLLECTION : childDesc;
				}
				if (childDesc >= 0L && metaIdx != ObjectMeta.IDX_GENERIC && metaIdx != ObjectMeta.IDX_MAP) throwTypeMismatch(meta, context, idx , OBJECT_INSTEAD_OF_ARRAY);
				if (isPrimitive && childDesc < 0L) {
					pos++;
					meta.set(this, context, idx, parsePrimitiveArray(childDesc));
				} else if (recursionDeep >= limitDepth) {
					meta.set(this, context, idx, runStateEngine(arrPassDesc, arrFallbackMeta.start(this), arrFallbackMeta, 0));
				} else {
					pos++;
					meta.set(this, context, idx, parseArrayRecursive(arrFallbackMeta, recursionDeep + 1));
				}
			}
			default -> throwInvalid("Unexpected byte["+buffer[pos]+"] instead of VALUE");
			}
			idx++;
			if (pos < limit && buffer[pos] == ',') {
				pos++;
				expectValue = true;
			} else if (pos < limit && buffer[pos] == ']') {
				pos++;
				return meta.end(this, context);
			} else {
				expectValue = consumeCommaSlow();
				if (!expectValue && (pos >= limit || buffer[pos] != ']')) {
					throwTypeMismatch(meta, context, idx, "Comma or closing bracket expected");
				}
			}
		}
	}

	/**
	 * Throws a detailed type mismatch exception.
	 * Extracted into a separate method to keep the bytecode footprint
	 * of the hot path minimal for optimal JIT inlining.
	 */
	private void throwTypeMismatch(final ObjectMeta meta, final Object context, final int targetIdx, final String baseMsg) {
		var className = "UnknownClass";
		var fieldName = "unknownField";
		var fieldType = "unknownType";
		if (meta != null) {
			if (meta.className instanceof final String t) className = t;
			if (meta.metaType == ObjectMeta.TYPE_MAP) {
				if (context instanceof final ParseContext pc && pc.currentKey != null) {
					fieldName = String.valueOf(pc.currentKey);
				}
				if (meta.genericCompType != null) {
					fieldType = meta.genericCompType.getTypeName();
				} else if (meta.types != null && meta.types.length > 0 && meta.types[0] != null) {
					fieldType = meta.types[0].getTypeName();
				}
			} else if (targetIdx >= 0 && meta.components != null && targetIdx < meta.components.length) {
				final var c = meta.components[targetIdx];
				fieldName = c.name();
				fieldType = c.valueType().getTypeName();
			} else if (meta.metaType == ObjectMeta.TYPE_COLLECTION || meta.metaType == ObjectMeta.TYPE_OBJ_ARRAY) {
				fieldName = "[" + targetIdx + "]";
				if (meta.genericCompType != null) fieldType = meta.genericCompType.getTypeName();
				else if (meta.types != null && meta.types.length > 0 && meta.types[0] != null) fieldType = meta.types[0].getTypeName();
			}
		}
		throwInvalid(baseMsg + " for field[" + targetIdx + "] {" + fieldType + "} '" + fieldName + "' in target class '" + className + "'");
	}
}