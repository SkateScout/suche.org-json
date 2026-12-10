package org.suche.json;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import org.suche.json.JsonOutputStream.Flags;
import org.suche.json.JsonOutputStream.TimeFormat;

sealed interface InternalEngine extends JsonEngine permits EngineImpl {
	ObjectMeta              metaOf   (Type clazz);
	MetaConfig              config   ();
	KeyValueObject[]        ofComplex( final Class<?> c);
	UnaryOperator<Object>   transformer(Class<?> c);
	boolean                 hasCoreTransformer();
	ObjectMeta[]            metaCache();
	int resolveEngineObjectDescriptor(Type type, Type valueType);
}

final class EngineImpl implements InternalEngine {
	private static final int MOG_IGNORE = Modifier.INTERFACE | Modifier.ABSTRACT;

	// 1. TypeRecord now stores Type and resolves the rawClass once in advance
	private static class TypeRecord {
		final Type type;
		final Class<?> rawClass;
		final Object   mutex = new Object();
		volatile ObjectMeta            metaObject;
		volatile KeyValueObject[]      kv;
		volatile UnaryOperator<Object> transformer;
		volatile int                   cacheIndex = -1;
		boolean building = false; // Prevents circular dependency infinite loops

		public TypeRecord(final Type t) {
			this.type = t;
			this.rawClass = GernericsHandler.resolveClass(t);
		}
		@Override public String toString() { return "TypeRecord [type=" + type + "]"; }
	}

	private boolean hasCoreTransformer = false;
	private boolean skipInvalid = false;
	private boolean failOnUnknownProperties = false;

	// 2. Cache key is now java.lang.reflect.Type
	private final ConcurrentHashMap<Type, TypeRecord> typeRecordCache = new ConcurrentHashMap<>();
	private TypeRecord getTypeRecord(final Type c) {
		final var tr = typeRecordCache.get(c);
		return tr != null ? tr : typeRecordCache.computeIfAbsent(c, TypeRecord::new);
	}

	void putMeta(final Type c, final ObjectMeta m) {
		final var t = getTypeRecord(c);
		t.metaObject = m;
		t.cacheIndex = m.cacheIndex;
	}

	private final ObjectMeta[] metaCache = new ObjectMeta[32768];
	private       int        metaCacheSize = ObjectMeta.IDX_CUSTOM_START;
	private final ObjectMeta defaultMapMeta       ; // -> ObjectMeta.IDX_MAP
	private final ObjectMeta genericCollectionMeta;
	private final ObjectMeta genericArrayMeta;
	private       int        maxRecursiveDepth = 128;
	private       boolean    ignoreTrailing = false;
	final MetaConfig cfg;
	private final ObjectMeta[] dynamicMetaCache;
	private int dynamicMetaCount = 0;
	private final int flags;

	@Override public JsonEngine    ignoreTrailing(final boolean v) { ignoreTrailing = v; return this; }
	@Override public boolean ignoreTrailing() { return ignoreTrailing; }
	@Override public void    maxRecursiveDepth(final int v) { if(v <= 128) this.maxRecursiveDepth = v; }
	@Override public int     maxRecursiveDepth() { return maxRecursiveDepth; }
	@Override public ObjectMeta[] metaCache() { return metaCache; }
	@Override public JsonEngine    skipInvalid(final boolean v) { this.skipInvalid = v; return this; }
	@Override public boolean skipInvalid() { return skipInvalid; }
	@Override public JsonEngine    failOnUnknownProperties(final boolean v) { this.failOnUnknownProperties = v; return this; }
	@Override public boolean failOnUnknownProperties() { return failOnUnknownProperties; }

	final Collection<Predicate<Class<?>>> autoPojo = new CopyOnWriteArrayList<>();
	@Override public void autoPojo(final Predicate<Class<?>> p) { autoPojo.add(p); }

	// Used by metaIdOf getDynamicMetaId(Synchronized)
	synchronized int registerMeta(final ObjectMeta meta) {
		if (meta != null && meta.cacheIndex >= 0) return meta.cacheIndex;
		if (metaCacheSize >= metaCache.length) throw new IllegalStateException();
		final var index = metaCacheSize++;
		if (meta != null) metaCache[index] = meta;
		return index;
	}

	EngineImpl(final MetaConfig config) {
		this.cfg = config;
		this.dynamicMetaCache = new ObjectMeta[config.dynamicMetaCacheSize()];
		this.defaultMapMeta        = new ObjectMeta(this, null, Map   .class, ObjectMeta.IDX_MAP);
		this.genericCollectionMeta = new ObjectMeta(this, null, Object.class, ObjectMeta.TYPE_COLLECTION, ObjectMeta.IDX_COLLECTION);
		this.genericArrayMeta      = new ObjectMeta(this, null, Object.class, ObjectMeta.TYPE_OBJ_ARRAY, ObjectMeta.IDX_OBJ_ARRAY);

		metaCache[ObjectMeta.IDX_MAP       ] = defaultMapMeta;
		metaCache[ObjectMeta.IDX_COLLECTION] = genericCollectionMeta;
		metaCache[ObjectMeta.IDX_OBJ_ARRAY ] = genericArrayMeta;
		var f = 0;
		if(config.skipDefaultNulls ()) f |= JsonOutputStream.SKIP_NULL;
		if(config.skipDefaultValues()) f |= JsonOutputStream.SKIP_FALSE;
		if(config.setEmpty         ()) f |= JsonOutputStream.SKIP_EMPTY;
		if(config.enumObject       ()) f |= JsonOutputStream.ENUM_OBJECT;
		// boolean                  setNumeric0       ,
		this.flags = f;
		putMeta(Object.class, defaultMapMeta);
		putMeta(Map.class, defaultMapMeta);
	}

	static long createTypeDesc(final boolean isArray, final boolean isPrimitive, final int cacheIndex) {
		var desc = (long) cacheIndex << 1;
		if (isArray) desc |= 0x8000000000000000L;
		if (isPrimitive) desc |= 1L;
		return desc;
	}

	@Override public int resolveEngineObjectDescriptor(final Type type, final Type valueType) {
		final Class<?> rawType = GernericsHandler.resolveClass(type);

		if (rawType.isArray()) {
			final Class<?> rawVal = GernericsHandler.resolveClass(valueType);
			final var compType = rawVal != null && rawVal != Object.class ? rawVal : rawType.componentType();
			return this.getDynamicMetaId(rawType, compType, ObjectMeta.TYPE_OBJ_ARRAY);
		}
		if (Collection.class.isAssignableFrom(rawType)) return this.getDynamicMetaId(type, valueType, ObjectMeta.TYPE_COLLECTION);
		if (Map       .class.isAssignableFrom(rawType)) return this.getDynamicMetaId(type, valueType, ObjectMeta.TYPE_MAP       );

		return metaIdOf(valueType != null && valueType != Object.class ? valueType : type);
	}

	// Not used in hot path only by resolveDescriptor in Constructor
	synchronized int getDynamicMetaId(final Type baseType, final Type compType, final int targetMetaType) {
		final var searchType = compType == null ? Object.class : compType;
		final var searchBase = baseType == null ? Object.class : baseType;

		final Class<?> rawType = GernericsHandler.resolveClass(searchType);
		final Class<?> rawBase = GernericsHandler.resolveClass(searchBase);

		if (rawType == Object.class && (rawBase == Object.class || rawBase == Map.class || rawBase == Set.class || rawBase == Collection.class)) {
			return switch (targetMetaType) {
			case ObjectMeta.TYPE_COLLECTION -> ObjectMeta.IDX_COLLECTION;
			case ObjectMeta.TYPE_OBJ_ARRAY  -> ObjectMeta.IDX_OBJ_ARRAY;
			case ObjectMeta.TYPE_MAP        -> ObjectMeta.IDX_MAP;
			default                         -> ObjectMeta.IDX_GENERIC;
			};
		}

		for (var i = 0; i < dynamicMetaCount; i++) {
			if (dynamicMetaCache[i].metaType == targetMetaType && dynamicMetaCache[i].genericCompType.equals(searchType) && dynamicMetaCache[i].genericBaseType.equals(searchBase))
				return dynamicMetaCache[i].cacheIndex;
		}

		final ObjectMeta m;
		if (targetMetaType == ObjectMeta.TYPE_MAP) m = new ObjectMeta(this, searchBase, searchType, registerMeta(null));
		else m = new ObjectMeta(this, searchBase, searchType, targetMetaType, registerMeta(null));

		metaCache[m.cacheIndex] = m;
		if (dynamicMetaCount < dynamicMetaCache.length) dynamicMetaCache[dynamicMetaCount++] = m;
		else if (dynamicMetaCount == dynamicMetaCache.length) {
			System.err.println("JSON Engine Warning: dynamicMetaCache limit (" + dynamicMetaCache.length + ") reached. Please increase dynamicMetaCacheSize in MetaConfig to avoid performance degradation.");
			dynamicMetaCount++;
		}
		return m.cacheIndex;
	}

	static boolean isJDKClass(final Class<?> clazz) {
		if (clazz == null) return false;
		final var name = clazz.getName();

		// Wenn es keine offizielle Java/JDK-Klasse ist, direkt erlauben
		if (!name.startsWith("java.") && !name.startsWith("javax.") &&
				!name.startsWith("sun.") && !name.startsWith("com.sun.")) {
			return false;
		}

		// WICHTIG: Standard-Collections und Maps MÜSSEN erlaubt bleiben!
		if (Collection.class.isAssignableFrom(clazz) || Map.class.isAssignableFrom(clazz)) {
			return false;
		}

		// Alles andere aus dem JDK (wie GregorianCalendar, Date, Thread etc.) ist KEIN Pojo!
		return true;
	}

	// 4. The core: metaIdOf with native GenericsHandler integration
	int metaIdOf(final Type type) {
		if (type == null || type == Object.class|| type == Map.class) return ObjectMeta.IDX_MAP;
		final var t = getTypeRecord(type);
		final Class<?> clazz = t.rawClass;

		if (clazz == Map.class && !(type instanceof ParameterizedType)) return ObjectMeta.IDX_MAP;

		if (t.cacheIndex == -1) {
			synchronized (t.mutex) {
				if (t.cacheIndex == -1) t.cacheIndex = registerMeta(null);
			}
		}
		if (t.metaObject != null) return t.cacheIndex;

		synchronized (t.mutex) {
			if (t.metaObject != null || t.building) return t.cacheIndex;
			t.building = true;

			if (Collection.class.isAssignableFrom(clazz) || Map.class.isAssignableFrom(clazz)) {
				final var valType = GernericsHandler.extractValueType(type, clazz);
				final var targetMetaType = Map.class.isAssignableFrom(clazz) ? ObjectMeta.TYPE_MAP : ObjectMeta.TYPE_COLLECTION;
				if (!clazz.getName().startsWith("java.util.") && clazz != Map.class && clazz != Set.class && clazz != Collection.class) {
					final var customId = registerMeta(null);
					final var m = targetMetaType == ObjectMeta.TYPE_MAP ? new ObjectMeta(this, type, valType, customId) : new ObjectMeta(this, type, valType, targetMetaType, customId);
					t.cacheIndex = customId;
					t.metaObject = m;
					metaCache[customId] = m;
					t.building = false;
					return customId;
				}
				final var dynId = getDynamicMetaId(type, valType, targetMetaType);
				t.cacheIndex = dynId;
				t.metaObject = metaCache[dynId];
				t.building   = false;
				return dynId;
			}

			final ObjectMeta r;
			if      ( clazz.isSealed    ()) r = SealedUnionMapper.build(this, clazz, t.cacheIndex);
			else if (clazz.isArray()) {
				final var compType = clazz.componentType();
				final var dynId = getDynamicMetaId(clazz, compType, ObjectMeta.TYPE_OBJ_ARRAY);
				t.cacheIndex = dynId;
				t.metaObject = metaCache[dynId];
				t.building   = false;
				return dynId;
			}
			else if (clazz.isPrimitive () || clazz.isArray() || 0 != (clazz.getModifiers() & MOG_IGNORE) || isJDKClass(clazz)) r = ObjectMeta.NULL;
			else if ( clazz.isRecord    ()) r = ObjectMeta.ofRecord(this, type, clazz.asSubclass(Record.class), t.cacheIndex);
			else if ( clazz.isEnum      ()) r = ObjectMeta.ofEnum(this, clazz.asSubclass(Enum.class), t.cacheIndex);
			else                            r = ObjectMeta.ofPojo(this, type, clazz, t.cacheIndex);
			t.metaObject = r;
			if (r != ObjectMeta.NULL) metaCache[t.cacheIndex] = r;
			t.building = false;
			return t.cacheIndex;
		}
	}

	@Override public ObjectMeta metaOf(final Type clazz) {
		final var id = metaIdOf(clazz);
		if (id == ObjectMeta.IDX_GENERIC || metaCache[id] == null) return null;
		return metaCache[id];
	}

	@Override public JsonOutputStream jsonOutputStream(final OutputStream out, final TimeFormat timeFormat, final Flags... flags) { return JsonOutputStream.of(this, out, timeFormat, flags); }
	@Override public JsonOutputStream jsonOutputStream(final OutputStream out, final TimeFormat timeFormat, final int flags) { return JsonOutputStream.of(this, out, timeFormat, flags); }
	@Override public JsonOutputStream jsonOutputStream(final OutputStream out) { return JsonOutputStream.of(this, out, null, flags); }
	@Override public UnaryOperator<Object> transformer(final Class<?> c) { return getTypeRecord(c).transformer; }
	@Override public boolean    hasCoreTransformer() { return hasCoreTransformer; }
	@Override public <C> void   registerTransformer(final Class<C> c, final UnaryOperator<Object> f) {
		getTypeRecord(c).transformer = f;
		if (c.getClassLoader() == null || c.isArray()) hasCoreTransformer = true;
	}
	@Override public JsonInputStream jsonInputStream(final InputStream is) { return JsonInputStream.of(is, this); }
	@Override public JsonInputStream jsonInputStream(final byte[]      bs) { return JsonInputStream.of(bs, this); }
	@Override public MetaConfig config() { return cfg; }

	@Override
	public KeyValueObject[] ofComplex(final Class<?> c) {
		final var t = getTypeRecord(c);
		if (t.kv != null) return t.kv == KeyValueObject.NULL ? null : t.kv;
		synchronized (t.mutex) {
			if (t.kv != null) return t.kv == KeyValueObject.NULL ? null : t.kv;
			KeyValueObject[] rp = null;
			if (Record.class.isAssignableFrom(c)) return t.kv = KeyValueObject.ofRecord(c.asSubclass(Record.class), cfg);

			var isAutoPojo = false;
			for (final var p : autoPojo) if (p.test(c)) { isAutoPojo = true; break; }

			if (isAutoPojo) rp = KeyValueObject.registerComplex(c, cfg);
			else {
				// OUPUT-FIX: Wenn die Klasse bereits durch den InputStream als POJO (TYPE_INSTANTIATOR) geparst wurde, generieren wir auch den Output! $\rightarrow$ // OUTPUT-FIX: If the class was already parsed as a POJO (TYPE_INSTANTIATOR) by the InputStream, we also generate the output!
				final var mId = metaIdOf(c);
				if (mId >= 0 && metaCache[mId] != null && metaCache[mId].metaType == ObjectMeta.TYPE_INSTANTIATOR) {
					rp = KeyValueObject.registerComplex(c, cfg);
				}
			}
			t.kv = rp == null ? KeyValueObject.NULL : rp;
			return rp;
		}
	}
}